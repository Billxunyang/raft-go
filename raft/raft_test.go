package raft

import (
	"fmt"
	"testing"
)

// TestRaftInitialization 测试初始化
func TestRaftInitialization(t *testing.T) {
	// 1. 创建模拟的peers（先不用管网络，用nil）
	peers := make([]string, 3)

	// 2. 创建persister（内存模拟）
	persister := &DefaultPersister{}

	// 3. 创建apply channel
	applyCh := make(chan ApplyMsg, 100)

	// 4. 创建3个Raft节点
	rafts := make([]*Raft, 3)
	for i := 0; i < 3; i++ {
		rafts[i] = Make(i, peers, persister, applyCh)
	}

	// 5. 验证初始状态
	for i, rf := range rafts {
		term, isLeader := rf.GetState()
		if term != 0 {
			t.Errorf("节点%d的初始term应该是0，实际是%d", i, term)
		}
		if isLeader {
			t.Errorf("节点%d初始应该是follower，不是leader", i)
		}
		if rf.state != nodeStatFlower {
			t.Errorf("节点%d初始状态应该是Follower", i)
		}
	}

	fmt.Println("✅ 所有节点初始化正确")
}
