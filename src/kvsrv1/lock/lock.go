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
	// You may add code here
	lockName    string       // 锁名称
	clientId    string       // 客户Id
	locked      bool         // 锁的状态
	lastVersion rpc.Tversion // 最近一次的版本号
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{
		ck:       ck,
		lockName: lockname,
		clientId: kvtest.RandValue(8),
		locked:   false,
	}

	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	for {
		value, version, err := lk.ck.Get(lk.lockName)
		switch err {
		case rpc.ErrNoKey:
			putErr := lk.ck.Put(lk.lockName, lk.clientId, 0)
			if putErr == rpc.OK {
				lk.locked = true
				lk.lastVersion = 1 // 新建的是 1
				return
			}
		case rpc.OK:
			if value == "" {
				// 锁没有被持有
				putErr := lk.ck.Put(lk.lockName, lk.clientId, version)
				if putErr == rpc.OK {
					lk.locked = true
					lk.lastVersion = version + 1 // 新建的是 1
					return
				}
			} else if value == lk.clientId {
				lk.locked = true
				lk.lastVersion = version
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

}

func (lk *Lock) Release() {
	// Your code here
	if !lk.locked {
		return
	}
	for {
		value, version, err := lk.ck.Get(lk.lockName)
		switch err {
		case rpc.ErrNoKey:
			lk.locked = false
			return
		case rpc.OK:
			if lk.clientId == value {
				// 释放
				putErr := lk.ck.Put(lk.lockName, "", version)
				if putErr == rpc.OK {
					lk.locked = false
					return
				}
				continue
			} else {
				lk.locked = false
				return
			}
		default:

		}
		time.Sleep(10 * time.Millisecond)
	}

}
