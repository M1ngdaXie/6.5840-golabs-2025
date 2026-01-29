package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)
type ByKey []KeyValue


func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

//
// Map functions return a slice of KeyValue.
//
type KeyValue struct {
	Key   string
	Value string
}
//function to do the map task 
//1. open file
//2. read the file
//3. partition the key and values
//4. write it to the output files
//5. reports
func performMap(reply *AskTaskReply, mapf func(string, string) []KeyValue){
    fmt.Printf("开始执行 Map 任务 %d: 文件名 %s\n", reply.TaskID, reply.Filename)
    filename := reply.Filename
    taskID := reply.TaskID
    //open a file
    file, err := os.Open(filename)
    if err != nil {
        fmt.Printf("cant opne file %s", filename, err)
        return
    }
    //read the file content
    content, err := io.ReadAll(file)
    file.Close()
    if err != nil{
        fmt.Printf("cant read file %s", filename)
    }
    //use the mapf function to cut content into pieces e.g.(Apple : 1, Banana : 1)
    kva := mapf(filename, string(content))
    nreduce := reply.NReduce
    //!important partitions with hashfunction
    //it will finally became this 
    //buckets[0] = [("apple",1), ("apple",1)]
    //buckets[1] = []
    //buckets[2] = [("banana",1)]
    buckets := make([][]KeyValue, nreduce)
    // the same word will go to same the spot thus we have a good partition
    for _, kv := range kva{
        bucketId := ihash(kv.Key) % nreduce
        buckets[bucketId] = append(buckets[bucketId], kv)
    }
    //write in local disk, required filename is mr-X-Y, X for map taskid, Y for reduceid
    //use atomic writes: write to temp file first, then rename
    for i := 0; i < nreduce; i++{
        fmt.Printf("Start to write in disk of file : mr-%d-%d", taskID, i)
        outputFilename := fmt.Sprintf("mr-%d-%d", reply.TaskID, i)

        // Create temp file in current directory for atomic rename (must be same filesystem)
        tempFile, err := os.CreateTemp(".", "mr-tmp-*")
        if err != nil{
            fmt.Printf("Cant create temp files %s", err)
            continue
        }
        enc := json.NewEncoder(tempFile)
        for _, kv := range buckets[i]{
            err := enc.Encode(&kv)
            if err != nil{
                fmt.Printf("Error in writing files : ", err)
            }
        }
        tempFile.Close()
        // Atomic rename
        os.Rename(tempFile.Name(), outputFilename)
    }
    report := ReportTaskArgs{
            TaskType: TaskTypeMap,
            TaskID: taskID,
        }
        reportReply := ReportTaskReply{}

        call("Coordinator.ReportTaskProcess", &report, &reportReply)
        fmt.Printf("Map mission %d finished, generated %d intermeidate。\n", reply.TaskID, nreduce)
}
//function to do the reduce task
//
func performReduce(reply *AskTaskReply, reducef func(string, []string) string)  {
    fmt.Printf("开始执行 Reduce 任务 %d: 文件名 %s\n", reply.TaskID, reply.Filename)
    nmap := reply.NMap
    taskID := reply.TaskID
    intermediate := []KeyValue{}
    for i := 0 ; i < nmap; i++{
        filename := fmt.Sprintf("mr-%d-%d", i, taskID)
        file, err := os.Open(filename)
       if(err != nil){
           fmt.Print("Cant open file", err)
           continue
       }
        defer file.Close()
       //decode file from json to kv
       dec := json.NewDecoder(file)
       for {
        var kv KeyValue
        if err := dec.Decode(&kv); err != nil{
            break
        }
        intermediate = append(intermediate, kv)
       }
    }
    sort.Sort(ByKey(intermediate))
    oname := fmt.Sprintf("mr-out-%d", taskID)
    // Use atomic write: write to temp file in current dir (same filesystem for rename)
    tempFile, err := os.CreateTemp(".", "mr-out-tmp-*")
    if err != nil {
        log.Fatal("Cannot create temp reduce output file:", err)
    }
    ofile := tempFile
   i := 0
   for i < len(intermediate) {
       j := i + 1
       for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key{
           j++
       }
       values := []string{}
       for k := i; k < j; k++{
           values = append(values, intermediate[k].Value)
       }
       output := reducef(intermediate[i].Key, values)


       fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)
       i = j
   }
   ofile.Close()
   // Atomic rename
   os.Rename(tempFile.Name(), oname)
   reportArgs := ReportTaskArgs{
       TaskType: TaskTypeReduce,
       TaskID:   taskID,
   }
   reportReply := ReportTaskReply{}
   call("Coordinator.ReportTaskProcess", &reportArgs, &reportReply)
}


//
// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
//
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}


//
// main/mrworker.go calls this function.
//
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
    for {
       // 1. 问 Coordinator 要任务
       args := AskTaskArgs{}
       reply := AskTaskReply{}
      
       // 注意：如果 Coordinator 挂了或全部结束，call 会返回 false
       ok := call("Coordinator.AskTask", &args, &reply)
       if !ok {
           fmt.Println("Coordinator 没反应，可能是任务全做完了，我下班了。")
           break
       }
       // 2. 根据任务类型干活
       switch reply.Type {
       case TaskTypeMap:
           performMap(&reply, mapf)
       case TaskTypeReduce:
           performReduce(&reply, reducef)
       case TaskTypeWait:
           // 暂时没任务，睡 1 秒再问
           time.Sleep(2*time.Second)
       case TaskTypeExit:
           return
       }
  
}
}

//
// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
//
func CallExample() {

	// declare an argument structure.
	args := AskTaskArgs{}

	// fill in the argument(s).

	// declare a reply structure.
	reply := AskTaskReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.AskTask", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.TaskID)
	} else {
		fmt.Printf("call failed!\n")
	}
}

//
// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
//
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
