package kvsrv

import (
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	tester "6.5840/tester1"
)

type Clerk struct {
	clnt   *tester.Clnt // RPC 客户端对象，用于发送请求
	server string       //服务器地址（标识）
}

func MakeClerk(clnt *tester.Clnt, server string) kvtest.IKVClerk {
	ck := &Clerk{
		clnt:   clnt,
		server: server,
	}
	// You may add code here.
	return ck
}

// Get fetches the current value and version for a key.  It returns
// ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
// 获取指定 key 的当前值和版本号
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// You will have to modify this function.
	args := &rpc.GetArgs{
		Key: key,
	}
	reply := &rpc.GetReply{}

	DPrintf("Get: starting for key=%s", key)
	// 无限重试直到成功（可靠网络下通常一次成功）
	for {
		ok := ck.clnt.Call(ck.server, "KVServer.Get", args, reply)
		DPrintf("Get: ok=%v, reply.Err=%v", ok, reply.Err)
		if ok {
			DPrintf("Get: breaking loop")
			// 只要 RPC 成功（网络层面成功），就认为收到了服务器的明确响应
			// 响应可能是 OK 或 ErrNoKey，都算有效结果，停止重试
			break
		}
		DPrintf("Get: retrying...")
		time.Sleep(100 * time.Millisecond)
		// 网络错误（超时、丢包等），继续重试
	}

	if reply.Err == rpc.ErrNoKey {
		return "", 0, rpc.ErrNoKey
	}

	return reply.Value, reply.Version, rpc.OK
}

// Put updates key with value only if the version in the
// request matches the version of the key at the server.  If the
// versions numbers don't match, the server should return
// ErrVersion.  If Put receives an ErrVersion on its first RPC, Put
// should return ErrVersion, since the Put was definitely not
// performed at the server. If the server returns ErrVersion on a
// resend RPC, then Put must return ErrMaybe to the application, since
// its earlier RPC might have been processed by the server successfully
// but the response was lost, and the Clerk doesn't know if
// the Put was performed or not.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
// 有条件地更新 key 的值，只有当客户端提供的 version 与服务器
// 上该 key 的当前版本完全相等时，才执行更新，并且服务器会将版本号加1.
func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	// You will have to modify this function.
	firstTry := true
	args := &rpc.PutArgs{
		Key:     key,
		Value:   value,
		Version: version,
	}

	reply := &rpc.PutReply{}

	// 无限重试直到成功（可靠网络下通常一次成功）
	for {

		DPrintf("Get: starting for key=%s value=%s", key, value)
		ok := ck.clnt.Call(ck.server, "KVServer.Put", args, reply)
		DPrintf("Get: ok:%v\n", ok)
		if ok {
			DPrintf("Get: breaking loop")
			// 无论返回什么错误，都直接返回
			if !firstTry {
				return rpc.ErrMaybe
			}
			return reply.Err
		}
		firstTry = false
		DPrintf("Get: retrying...")
		time.Sleep(100 * time.Millisecond)
		// 网络错误，重试
	}

}
