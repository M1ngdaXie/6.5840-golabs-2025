package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

  type TaskStatus int

  const(
	Idle TaskStatus = 0
	InProgress TaskStatus = 1
	IsComplete TaskStatus = 2
  )



type Coordinator struct {

	mu sync.Mutex

	Mapfiles []string

	MapStatus []TaskStatus

	ReduceStatus []TaskStatus

	nReduce int

	mapDoneSoFar int

	reduceDoneSoFar int

	mapStartTime []time.Time
   reduceStartTime [] time.Time


}

//function to assign the task when a work asks function will mainly do two things
//1 assign map task
//2 assign reduce task
func (c *Coordinator) AskTask(arg *AskTaskArgs, reply *AskTaskReply) error{
	//prevent race condition we will have a lock
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mapDoneSoFar < len(c.Mapfiles){
		//before we assign, we do a roll over others check if some thing is aleady working on it for 10 seconds
	for i, status := range c.MapStatus{
		if status == InProgress{
			if time.Since(c.mapStartTime[i]) > 10*time.Second {
				c.MapStatus[i] = Idle
				c.mapStartTime[i] = time.Now()
			}
		}
	}
	//map task assignment
	for i, status := range c.MapStatus{
		if status == Idle{
			reply.Type = TaskTypeMap
			reply.Filename = c.Mapfiles[i]
			reply.TaskID = i
			c.MapStatus[i] = InProgress
			reply.NReduce = c.nReduce
			c.mapStartTime[i] = time.Now()
			//!important every time just assign one task and then stop
			return nil
		}
	}
		reply.Type = TaskTypeWait
		return nil
	}
	
	//patrol over the scene
	for i, status := range c.ReduceStatus{
		if status == InProgress{
			if time.Since(c.reduceStartTime[i]) > 10*time.Second {
				c.ReduceStatus[i] = Idle
				c.reduceStartTime[i] = time.Now()
			}
		}
	}
	//reduce task assignment
	if c.mapDoneSoFar == len(c.Mapfiles) && c.reduceDoneSoFar < c.nReduce{
		for i, status := range c.ReduceStatus{
		if status == Idle{
			reply.Type = TaskTypeReduce
			reply.TaskID = i
			reply.NMap = len(c.Mapfiles)
			c.ReduceStatus[i] = InProgress
			c.reduceStartTime[i] = time.Now()
			//!important every time just assign one task and then stop
			return nil
		}
	}
	reply.Type = TaskTypeWait
	return nil
	}

	fmt.Printf("To sum up, Map task we have done %d, and the reduce task we have done %d, byebye", c.mapDoneSoFar, c.reduceDoneSoFar)
	reply.Type = TaskTypeExit
	return nil
}
//
// start a thread that listens for RPCs from worker.go
//
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}
func(c *Coordinator) ReportTaskProcess(report *ReportTaskArgs, reportReply *ReportTaskReply) error{
	c.mu.Lock()
    defer c.mu.Unlock()
    switch report.TaskType{
	case TaskTypeMap:
		if c.MapStatus[report.TaskID] != IsComplete {
            c.MapStatus[report.TaskID] = IsComplete // !关键修复
            c.mapDoneSoFar++
        }
    reportReply.Message = fmt.Sprintf(
        "Map report Message Received, good job, keep going, currently : %d / %d",
        c.mapDoneSoFar,
        len(c.Mapfiles),
	)
	case TaskTypeReduce:
		if c.ReduceStatus[report.TaskID] != IsComplete {
            c.ReduceStatus[report.TaskID] = IsComplete // !关键修复
            c.reduceDoneSoFar++
        }
		reportReply.Message = fmt.Sprintf(
        "Reduce report Message Received, good job, keep going, currently : %d / %d",
        c.reduceDoneSoFar,
        c.nReduce,
	)
	}
	return nil
}
//
// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
//
func (c *Coordinator) Done() bool {
    return c.reduceDoneSoFar >= c.nReduce
}

//
// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
//
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}
	c.nReduce = nReduce
	c.Mapfiles = files
	c.MapStatus = make([]TaskStatus, len(files))
	c.ReduceStatus = make([]TaskStatus, nReduce)
	c.mapDoneSoFar = 0
	c.reduceDoneSoFar = 0
	c.mapStartTime = make([]time.Time, len(files))
	c.reduceStartTime = make([]time.Time, nReduce)

	
	c.server()
	return &c
}
