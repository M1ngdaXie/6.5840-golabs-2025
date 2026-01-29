package kvsrv

import (
	"crypto/rand"
	"math/big"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	tester "6.5840/tester1"
)

type Clerk struct {
	clnt     *tester.Clnt
	clientId int64
	rapId    int64 // Request ID for deduplication
	server   string
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

func MakeClerk(clnt *tester.Clnt, server string) kvtest.IKVClerk {
	ck := &Clerk{clnt: clnt, server: server}
	ck.clientId = nrand()
	ck.rapId = 1
	return ck
}

// Get fetches the current value and version for a key.
//1. write GetArgs request to server.go
//2. keep trying the result until get one
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// Note: Get requests usually don't need deduplication in this specific lab
	// configuration because they are read-only and idempotent.
	args := rpc.GetArgs{
		ClientId: ck.clientId,
		Key:      key,
		RapId:    ck.rapId, 
	}
	
	for {
		reply := rpc.GetReply{}
		ok := ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
		if ok {
			return reply.Value, reply.Version, reply.Err
		}
		// If !ok (network error), the loop continues to retry forever.
	}
}

// Put updates key with value only if the version matches.
//1. Write the PutArgs request to server.go
//2. keep trying until get something, return ok, errversion, errmaybe(only not first time)
func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	ck.rapId++ // Each Put call is a new operation

	args := rpc.PutArgs{
		Key:      key,
		Value:    value,
		Version:  version,
		ClientId: ck.clientId,
		RapId:    ck.rapId,
	}

	firstAttempt := true
	for {
		reply := rpc.PutReply{}
		ok := ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply)

		if ok {
            // 修正点：
            // 1. 如果服务器返回 OK，直接返回 OK！不要管是不是重试。
            //    因为你的 Server 端有去重逻辑，它返回 OK 就说明真的成功了。
            if reply.Err == rpc.OK {
                return rpc.OK
            }
            
            // 2. 如果服务器返回 ErrNoKey，也直接返回。
            if reply.Err == rpc.ErrNoKey {
                return rpc.ErrNoKey
            }

            // 3. 只有当服务器返回 ErrVersion 时，才需要判断是不是 Maybe
            if reply.Err == rpc.ErrVersion {
                if firstAttempt {
                    return rpc.ErrVersion // 第一次就错，说明版本真不对
                } else {
                    return rpc.ErrMaybe   // 重试才错，可能是上一把其实成功了
                }
            }
        }

		// Network failure - retry with same rapId for deduplication
		firstAttempt = false
	}
}