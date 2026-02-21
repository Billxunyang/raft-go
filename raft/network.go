package raft

import (
	"sync"
)

// MemoryNetwork 是内存模拟的网络，所有节点共享此对象，用于查找彼此。
type MemoryNetwork struct {
	mu    sync.RWMutex
	nodes map[int]*Raft // 键是节点ID，值是节点的内存引用
}

func NewMemoryNetwork() *MemoryNetwork {
	return &MemoryNetwork{
		nodes: make(map[int]*Raft),
	}
}

// Register 注册一个节点到网络，这样其他节点可以通过ID找到它。
func (mn *MemoryNetwork) Register(node *Raft) {
	mn.mu.Lock()
	defer mn.mu.Unlock()
	mn.nodes[node.id] = node
}

// GetNode 根据ID获取一个节点的引用。用于模拟向该节点发送RPC。
func (mn *MemoryNetwork) GetNode(id int) *Raft {
	mn.mu.RLock()
	defer mn.mu.RUnlock()
	return mn.nodes[id]
}
