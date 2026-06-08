package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "sync"
import "time"

// 任务状态常量
const(
	TaskStatusIdle = 0 // 未开始
	TaskStatusInProgress = 1 // 执行中
	TaskStatusCompleted = 2 // 已完成
)

// 任务类型常量
const(
	TaskTypeMap = "map"
	TaskTypeReduce = "reduce"
	TaskTypeWait = "wait"
	TaskTypeExit = "exit"
)

// MapTask 结构体
type MapTask struct{
	Id int
	Filename string
	Status int
	StartAt time.Time // 记录任务开始时间，用于超时检测
}

// ReduceTask 结构体
type ReduceTask struct{
	Id int
	Status int
	StartAt time.Time
}

type Coordinator struct {
	// Your definitions here.
	// 锁，保护共享数据
	mu sync.Mutex

	// Map 任务相关
	mapTasks []MapTask
	nMap int // Map 任务总数
	mapDone bool // 所有 Map 是否完成

	// Reduce 任务相关
	reduceTasks []ReduceTask
	nReduce int // Reduce 任务总数
	reduceDone bool // 所有 Reduce 是否完成

	// 输入文件列表
	files []string
}

// Your code here -- RPC handlers for the worker to call.
func(c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error{
	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. 如果所有任务都完成了，通知 worker 退出
	if c.reduceDone{
		reply.TaskType = TaskTypeExit
		return nil
	}

	// 2. 先分配 Map 任务（如果还有未完成的 Map 任务）
	if !c.mapDone{
		// 检查是否有 idle 的 map 任务，或者超时的 in-progress 任务
		for i := 0; i < c.nMap ; i++{
			task := &c.mapTasks[i]
			if task.Status == TaskStatusIdle{
				// 分配 idle 任务
				task.Status = TaskStatusInProgress
				task.StartAt = time.Now()
				reply.TaskType = TaskTypeMap
				reply.TaskId = task.Id
				reply.Filename = task.Filename
				reply.NReduce = c.nReduce
				reply.NMap = c.nMap
				return nil
			}else if task.Status == TaskStatusInProgress && time.Since(task.StartAt) > 10*time.Second{
				// 超时任务，重新分配
				log.Printf("Map task %d timed out, reassigning",task.Id)
				task.StartAt = time.Now()
				reply.TaskType = TaskTypeMap
				reply.TaskId = task.Id
				reply.Filename = task.Filename
				reply.NReduce = c.nReduce
				reply.NMap = c.nMap
				return nil
			}
				
		}
		// 还有 Map 任务未完成，但当前没有可分配的（全部 in-progress 且未超时）
		reply.TaskType = TaskTypeWait
		return nil
	}

	// 3. Map 已完成，分配 Reduce 任务
	if !c.reduceDone{
		for i :=0; i < c.nReduce; i++{
			task := &c.reduceTasks[i]
			if task.Status == TaskStatusIdle{
				task.Status = TaskStatusInProgress
				task.StartAt = time.Now()
				reply.TaskType = TaskTypeReduce
				reply.TaskId = task.Id
				reply.NMap = c.nMap
				return nil
			}else if task.Status == TaskStatusInProgress && time.Since(task.StartAt) > 10*time.Second{
				log.Printf("Reduce task %d timed out, reassingning",task.Id)
				task.StartAt = time.Now()
				reply.TaskType = TaskTypeReduce
				reply.TaskId = task.Id
				reply.NMap = c.nMap
				return nil
			}
		}
		reply.TaskType = TaskTypeWait
		return nil
	}


	reply.TaskType = TaskTypeExit
	return nil

}


// ReportTaskDone RPC handler: worker 报告任务完成
func(c * Coordinator) ReportTaskDone(args *ReportTaskDoneArgs, reply *ReportTaskDoneReply) error{
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.TaskType == TaskTypeMap{
		if args.TaskId >= 0 && args.TaskId < c.nMap{
			c.mapTasks[args.TaskId].Status = TaskStatusCompleted
			log.Printf("Map task %d completed",args.TaskId)

			// 检查是否所有 Map 任务都完成了
			allDone := true
			log.Printf("c.nMap:%d",c.nMap)
			for i := 0; i < c.nMap; i++{
				if c.mapTasks[i].Status != TaskStatusCompleted{
					log.Printf("%d Map task not completed!\n",c.mapTasks[i].Id)
					allDone = false
					break
				}
			}
			if allDone{
				c.mapDone = true
				log.Println("All Map tasks completed!")
			}
		}
	}else if args.TaskType == TaskTypeReduce{
		if args.TaskId >= 0 && args.TaskId < c.nReduce{
			c.reduceTasks[args.TaskId].Status = TaskStatusCompleted
			log.Printf("Reduce task %d completed", args.TaskId)

			// 检查是否所有 Reduce 任务都完成了
			allDone := true
			for i := 0; i < c.nReduce; i++{
				if c.reduceTasks[i].Status != TaskStatusCompleted{
					allDone = false
					break
				}
			}
			if allDone{
				c.reduceDone = true
				log.Println("All Reduce tasks completed!")
			}
		}
	}

	reply.OK = true
	return nil
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}


// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	

	// Your code here.
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.reduceDone
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{
		files: files,
		nMap: len(files),
		nReduce: nReduce,
		mapDone: false,
		reduceDone: false,
	}

	// 初始化 Map 任务
	c.mapTasks = make([]MapTask, c.nMap)
	for i, filename := range files{
		c.mapTasks[i] = MapTask{
			Id: i,
			Filename: filename,
			Status: TaskStatusIdle,
		}
	}

	//初始化 Reduce 任务
	c.reduceTasks = make([]ReduceTask, nReduce)
	for i := 0; i < nReduce; i++{
		c.reduceTasks[i] = ReduceTask{
			Id: i,
			Status: TaskStatusIdle,
		}
	}

	log.Printf("Coordinator initialized: %d map tasks, %d reduce tasks", c.nMap, c.nReduce)

	c.server(sockname)
	return &c
}
