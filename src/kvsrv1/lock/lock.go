package lock

import (
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	name string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// Use l as the key to store the "lock state" (you would have to decide
// precisely what the lock state is).
func MakeLock(ck kvtest.IKVClerk, l string) *Lock {
	lk := &Lock{
		ck: ck,
		name: l,
	}

	return lk
}
/*
	A distributed lock in KVserver
	function Acquire()
	1. check the lock status in map
	2.if locked, wait a while and get a new version number retry until hit a answer
	3.if not locked, put the status as locked in map, if put is returning rpc.OK, will end
*/
func (lk *Lock) Acquire() {
	for{
		value, version, _ := lk.ck.Get(lk.name)
		if value != "" {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		err := lk.ck.Put(lk.name, "locked", version)
		if err == rpc.OK {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}
/*
	A distributed lock in KVserver
	function Release()
	1.get a version number for the lock
	2.change lock status to unlock(realease the lock)
*/
func (lk *Lock) Release() {
	for {
		// 1. 为了满足 Put 的接口要求，必须先拿到当前版本号
		//    虽然理论上只有持有锁的人才会 Release，不太会冲突，
		//    但必须按规矩来。
		_, ver, _ := lk.ck.Get(lk.name)

		// 2. 把值改回空字符串 ""，表示锁释放了
		err := lk.ck.Put(lk.name, "", ver)

		if err == rpc.OK {
			return
		}

		// 如果网络不好导致 Release 失败，必须重试，否则锁就永远释放不掉了
		time.Sleep(100 * time.Millisecond)
	}
}
