package kvsrv

import (
	"log"
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	tester "6.5840/tester1"
)

/*
	A CAS Map Server that stores data with a get and put function

	Items will have versions to make sure linearizability

	Linearizability is one way to define correctness for how a service
	behaves in the face of concurrent client requests. Roughly speaking,
	it specifies that the service should appear as if it executes client
	operations one at a time as they arrive.
*/
const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type Item struct {
	Value   string
	Version rpc.Tversion
}

type OperationContext struct {
	ReqId int64
	Reply rpc.Err
}

type KVServer struct {
	mu             sync.Mutex
	data           map[string]Item
	lastOperations map[int64]OperationContext
}

func MakeKVServer() *KVServer {
	kv := &KVServer{}
	kv.data = make(map[string]Item)
	kv.lastOperations = make(map[int64]OperationContext)
	return kv
}
/*
	A Get function that called by rpc server that return a value to reply
*/
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	item, ok := kv.data[args.Key]
	if ok {
		reply.Value = item.Value
		reply.Version = item.Version
		reply.Err = rpc.OK
	} else {
		reply.Value = ""
		reply.Version = 0
		reply.Err = rpc.ErrNoKey
	}
}

/*
	A Put function that called by rpc server that return reply.Err
	1. check the depulicate request, if ok, return the last request
	2. if the key does not exists and user expects a version that is greater than zero return err
	3. if do exist, increment the version and return, if the version is wrong, return ErrVersion
	4. add Records to LastOperation(cache) 
*/

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	DPrintf("Put: key=%s value=%s version=%d clientId=%d rapId=%d", args.Key, args.Value, args.Version, args.ClientId, args.RapId)

	// 1. Deduplication (At-Most-Once)
	// Check if we have seen this Request ID from this Client before.
	lastOp, seen := kv.lastOperations[args.ClientId]
	if seen && lastOp.ReqId == args.RapId {
		DPrintf("Put: duplicate detected, returning cached %v", lastOp.Reply)
		reply.Err = lastOp.Reply
		return
	}

	// 2. Process the Put logic
	item, exists := kv.data[args.Key]
	DPrintf("Put: key exists=%v current version=%d", exists, item.Version)

	if !exists {
		if args.Version == 0 {
			// Create new key, version becomes 1
			kv.data[args.Key] = Item{
				Value:   args.Value,
				Version: 1,
			}
			reply.Err = rpc.OK
		} else {
			// Key doesn't exist, but client expects a specific version > 0
			reply.Err = rpc.ErrNoKey
		}
	} else {
		if args.Version == item.Version {
			// Versions match, update value and increment version
			kv.data[args.Key] = Item{
				Value:   args.Value,
				Version: item.Version + 1,
			}
			reply.Err = rpc.OK
		} else {
			// Versions do not match
			reply.Err = rpc.ErrVersion
		}
	}

	DPrintf("Put: result=%v", reply.Err)

	// 3. Record the operation result for future deduplication
	kv.lastOperations[args.ClientId] = OperationContext{
		ReqId: args.RapId,
		Reply: reply.Err,
	}
}

func (kv *KVServer) Kill() {
}

func StartKVServer(ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []tester.IService {
	kv := MakeKVServer()
	return []tester.IService{kv}
}
