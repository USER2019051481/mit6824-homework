package mr

import "fmt"
import "log"
import "net/rpc"
import "hash/fnv"
import "os"
import "time"
import "encoding/json"
import "sort"

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator


// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.
	// Worker 主循环：不断向coordinator请求任务
	for{
		// 1. 准备 RPC 请求参数
		args := GetTaskArgs{
			WorkerId: os.Getpid(), // 使用进程ID作为worker标识
		}
		reply := GetTaskReply{}
		
		// 2. 调用 Coordinator 的 GetTask RPC
		ok := call("Coordinator.GetTask",&args,&reply)

		if !ok{
			// 无法连接 coordinator，说明 coordinator 已退出，worker 也应该退出
			fmt.Printf("Worker %d: cannot contact coordinator, exiting\n",os.Getpid())
			return 
		}

		// 3. 根据返回的任务类型处理
		switch reply.TaskType {
		case "map":
			fmt.Printf("Worker %d: got map task %d on file %s\n",
						os.Getpid(), reply.TaskId, reply.Filename)
			// 执行 Map 任务
			doMapTask(reply.TaskId, reply.Filename, reply.NReduce, mapf)
			// 通知coordinator 任务完成
			reportTaskDone("map", reply.TaskId)
		case "reduce":
			fmt.Printf("Worker %d: got reduce task %d\n",
						os.Getpid(), reply.TaskId)
			// 执行 Reduce 任务
			doReduceTask(reply.TaskId, reply.NMap, reducef)
			// 通知 coordinator 任务完成
			reportTaskDone("reduce", reply.TaskId)
		case "wait":
			// 没有可用任务，等待一段时间再请求
			fmt.Printf("Worker %d: no task available, waiting...\n",os.Getpid())
			time.Sleep(1 * time.Second)
		case "exit":
			// coordinator 通知退出
			fmt.Printf("Worker %d:exit signal received, shutting down\n",os.Getpid())
			return
		}
	
	}
	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
		return false
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}

// 执行 Map 任务
func doMapTask(taskId int, filename string, nReduce int,
				mapf func(string, string) []KeyValue){
					// 1. 读取输入文件
					content, err := os.ReadFile(filename)
					if err != nil{
						log.Fatalf("Worker %d: cannot read %v:%v",os.Getpid(), filename, err)
					}
					
					// 2. 调用 Map 函数，得到键值对切片
					kva := mapf(filename, string(content))

					// 3. 创建 nReduce 个桶，用于存放中间键值对
					intermediate := make([][]KeyValue, nReduce)
					for _, kv := range kva{
						// 使用 ihash 决定送到哪个 reduce 任务
						idx := ihash(kv.Key) % nReduce
						intermediate[idx] = append(intermediate[idx], kv)
					}

					// 4. 将每个桶写入对应的中间文件 mr-X-Y
					for i := 0 ; i < nReduce ; i++{
						intermediateFilename := fmt.Sprintf("mr-%d-%d",taskId,i)

						// 创建临时文件，实现原子写入
						tempFile, err := os.CreateTemp("", "mr-temp-*")
						if err != nil{
							log.Fatalf("Worker %d: cannot create temp file: %v",os.Getpid(),err)
						}

						// 使用 JSON 编码写入键值对
						enc := json.NewEncoder(tempFile)
						for _,kv := range intermediate[i]{
							err := enc.Encode(kv)
							if err != nil{
								log.Fatalf("Worker %d: encode error:%v",os.Getpid(),err)
							}
						}
						tempFile.Close()
						
						//原子性地重命名临时文件为最终文件名
						err = os.Rename(tempFile.Name(), intermediateFilename)
						if err != nil{
							log.Fatalf("Worker %d: rename error:%v",os.Getpid(),err)
						}
					}
					fmt.Printf("Worker %d:map task %d completed\n",os.Getpid(),taskId)
				}

// 执行 Reduce 任务
func doReduceTask(taskId int, nMap int,
				  reducef func(string, []string) string){
					// 1. 收集所有 Map 任务产生的，属于该 reduce 任务的中间文件
					// 文件命名规范：mr-X-Y，其中 X 是 map 任务编个号，Y 是 reduce 任务编号
					kva := []KeyValue{}

					for i := 0 ; i < nMap; i++{
						filename := fmt.Sprintf("mr-%d-%d",i,taskId)
						file, err := os.Open(filename)
						if err != nil{
							// 可能某些 map 任务还没完成，这里先简单处理
							log.Printf("Worker %d: cannot open %v %v",os.Getpid(), filename, err)
							continue
						}
						dec := json.NewDecoder(file)
						for{
							var kv KeyValue
							if err := dec.Decode(&kv); err != nil{
								break
							}
							kva = append(kva, kv)
						}
						file.Close()
					}

					// 2. 按键排序（使用 Go 的 sort 包）
					sort.Slice(kva, func(i, j int) bool{
						return kva[i].Key < kva[j].Key
					})

					// 3. 调用 Reduce 函数并写入输出文件
					outputFilename := fmt.Sprintf("mr-out-%d",taskId)
					tempFile, err := os.CreateTemp("","mr-out-temp-*")
					if err != nil{
						log.Fatalf("Worker %d: cannot create temp file:%v",os.Getpid(), err)
					}
					
					// 4. 遍历排序后的键值对，对相同的 key 的值进行聚合
					i := 0
					for i < len(kva){
						j := i + 1
						// 找到所有相同 key 的连续位置
						for j < len(kva) && kva[j].Key == kva[i].Key{
							j++
						}

						// 收集该 key 的所有 values
						values := []string{}
						for k := i ; k < j ; k++{
							values = append(values, kva[k].Value)
						}

						// 调用 Reduce 函数
						output := reducef(kva[i].Key, values)

						// 写入输出文件
						fmt.Fprintf(tempFile, "%v %v\n",kva[i].Key, output)

						i = j
						 
					}
					tempFile.Close()
					err = os.Rename(tempFile.Name(), outputFilename)
					if err != nil{
						log.Fatalf("Worker %d: rename error: %v",os.Getpid(), err)
					}
					fmt.Printf("Worker %d: reduce task %d completed\n",os.Getpid(), taskId)
				  }

// 通知 coordinator 任务已完成
func reportTaskDone(taskType string, taskId int){
	fmt.Printf("Worker %d: taskType %s taskId %d coming reportTaskDone\n",
					os.Getpid(), taskType, taskId)
	args := ReportTaskDoneArgs{
		TaskType: taskType,
		TaskId: taskId,
	}
	reply := ReportTaskDoneReply{}

	ok := call("Coordinator.ReportTaskDone", &args, &reply)
	if !ok{
		fmt.Printf("Worker %d: failed to report %s task %d done\n",
					os.Getpid(), taskType, taskId)
	} else if reply.OK{
		fmt.Printf("Worker %d: successfully reported %s task %d done\n",
					os.Getpid(), taskType, taskId)
	}
}










