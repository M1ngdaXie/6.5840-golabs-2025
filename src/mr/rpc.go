package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
)

//
// example to show how to declare the arguments
// and reply for an RPC.
//

// src/mr/rpc.go

// 1. 定义任务类型，防止搞混
type TaskType int

const (
    TaskTypeMap    TaskType = 0
    TaskTypeReduce TaskType = 1
    TaskTypeWait   TaskType = 2 // 暂时没活，Worker你先睡会儿
    TaskTypeExit   TaskType = 3 // 全部做完了，Worker你可以下班了
)

// 2. Worker 请求任务的参数 (其实是空的，因为Worker只是伸手要活)
type AskTaskArgs struct {
    // 暂时不需要传什么，除非你想加 WorkerID
}

// 3. Coordinator 回复任务的结构体 (最关键的部分！)
type AskTaskReply struct {
    Type      TaskType // 任务类型：是 Map 还是 Reduce？
    TaskID    int      // 任务编号：比如是第 3 个 Map 任务
    Filename  string   // Map任务独有：你要处理哪个文件？
    NReduce   int      // Map任务独有：总共有多少个 Reduce 任务？(用于哈希取模)
    NMap      int      // Reduce任务独有：总共有多少个 Map 任务？(用于去读多少个文件)
}

// Worker 汇报任务完成的参数
type ReportTaskArgs struct {
    TaskType TaskType
    TaskID   int
}

type ReportTaskReply struct {
    Message string
}


// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
