package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type GetTaskArgs struct{
	WorkerId int  // worker的唯一标识，用于调试
}

// GetTask RPC：Coordinator 返回任务时的回复
type GetTaskReply struct{
	TaskType string // "map","reduce","wait","exit"
	TaskId int // 任务编号(map id 或 reduce id)
	Filename string // Map任务的输入文件路径（仅map任务需要）
	NReduce int // Reduce任务总数（map任务需要，用于分区）
	NMap int // Map任务总数（reduce任务需要，用于读取中间文件）
}

type ReportTaskDoneArgs struct{
	TaskType string
	TaskId int
}

type ReportTaskDoneReply struct{
	OK bool
}


