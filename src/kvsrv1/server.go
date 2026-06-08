package kvsrv

import (
	"log"
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/tester1"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type KeyValue struct{
	Value string
	Version rpc.Tversion
}

type KVServer struct {
	mu sync.Mutex
	store map[string]KeyValue
	// Your definitions here.
}

func MakeKVServer() *KVServer {
	kv := &KVServer{
		store: make(map[string]KeyValue),
	}
	// Your code here.
	return kv
}

// Get returns the value and version for args.Key, if args.Key
// exists. Otherwise, Get returns ErrNoKey.
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	kvp, ok := kv.store[args.Key]
	if !ok{
		reply.Err = rpc.ErrNoKey
		return
	}
	reply.Value = kvp.Value
	reply.Version = kvp.Version
	reply.Err = rpc.OK
	// Your code here.
}

// Update the value for a key if args.Version matches the version of
// the key on the server. If versions don't match, return ErrVersion.
// If the key doesn't exist, Put installs the value if the
// args.Version is 0, and returns ErrNoKey otherwise.
func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here.
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kvp, ok := kv.store[args.Key]
	DPrintf("ok = %v,kvp.Versio = %d\n", ok, kvp.Version)
	if !ok{
		if args.Version == 0{
			kv.store[args.Key] = KeyValue{
				Value: args.Value,
				Version: 1,
			}
			reply.Err = rpc.OK
		}else{
			// Version > 0 但 key 不存在
			reply.Err = rpc.ErrNoKey
		}
		DPrintf("reply.Err: %s\n",reply.Err)
		return
	}

	if args.Version != kvp.Version{
		DPrintf("args.Version != kvp.Version")
		reply.Err = rpc.ErrVersion
		return
	}

	kv.store[args.Key] = KeyValue{
		Value: args.Value,
		Version: args.Version + 1,
	}
	reply.Err = rpc.OK
}



// You can ignore all arguments; they are for replicated KVservers
func StartKVServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []any {
	kv := MakeKVServer()
	return []any{kv}
}
