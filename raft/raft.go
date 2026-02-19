package raft

import (
	"math/rand"
	"sync"
	"time"
)

const (
	nodeStatInit nodeState = iota
	nodeStatFlower
	nodeStatCandidate
	nodeStatLeader
)

type nodeState int

// RPC 消息接口
type RPC interface {
	// AppendEntries 复制日志或心跳
	AppendEntries(req AppendEntriesReq) (reply AppendEntriesReply)
	// RequestVote 发起投票
	RequestVote(req VoteReq) (reply VoteReply)
}

type AppendEntriesReq struct {
	term         int
	leaderId     int
	preLogIndex  int
	preLogTerm   int
	entrirs      []logEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	term    int
	success bool
}

type logEntry struct {
	command interface{}
	term    int
}

type VoteReq struct {
	term         int
	candidateId  int
	lastLogIndex int
	lastLogTerm  int
}

type VoteReply struct {
	term        int
	voteGranted bool
}

// Persister 持久化器接口
type Persister interface {
	// ReadRaftState 读取Raft持久化状态
	ReadRaftState() []byte

	// SaveRaftState 保存Raft持久化状态
	SaveRaftState([]byte)

	// RaftStateSize 获取Raft状态的大小
	RaftStateSize() int
}

// DefaultPersister 默认的内存持久化器实现
type DefaultPersister struct {
	mu    sync.Mutex
	state []byte // 存储序列化的 Raft 状态
}

// ReadRaftState 实现 Persister 接口
func (dp *DefaultPersister) ReadRaftState() []byte {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	return dp.state
}

// SaveRaftState 实现 Persister 接口
func (dp *DefaultPersister) SaveRaftState(data []byte) {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	dp.state = data
}

// RaftStateSize 实现 Persister 接口
func (dp *DefaultPersister) RaftStateSize() int {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	return len(dp.state)
}

// RaftNode 节点的核心接口（先定义，后实现）
type RaftNode interface {
	// Start 供外部调用提交命令
	Start(command interface{}) (index, term int, isLeader bool)
	// GetState 获取当前状态
	GetState() (term int, isLeader bool)
}

type Raft struct {
	// 自身状态 1 flower 2 candidate 3 leader
	state nodeState
	// 自身序号
	id int
	// 因为并发操作所以要上锁
	mu *sync.Mutex
	// 其他节点 的ip
	peer []string
	// 应用到状态机要保持顺序
	applyCh chan ApplyMsg
	// 优雅的关闭标记位
	dead int
	// 持久化器
	persister Persister
	// 选举超时
	electionTimeout     time.Duration
	lastHeardFromLeader time.Time // 上次收到合法心跳的时间

	// 需要持久化的状态
	currentTerm int
	// 发起选举的候选人id，如果不投票为-1 表示null
	voteFor int
	log     []logEntry
	// 易失性状态 存在本地内存的
	// 已提交至状态机的index
	commitIndex int
	// 已被状态机应用的index
	lastApplied int
	// leader专属字段 这个两个字段是用来做日志复制的时候记录应该给哪个节点发送哪一个index的日志
	nextIndex  []int
	matchIndex []int
}

type ApplyMsg struct {
}

func Make(id int, peers []string, persister Persister, applyCh chan ApplyMsg) (rf *Raft) {
	rf = &Raft{
		id:        id,
		peer:      peers,
		persister: persister,
		applyCh:   applyCh,
	}
	rf.mu = &sync.Mutex{}
	// 论文图2初始化
	rf.currentTerm = 0
	rf.voteFor = -1
	rf.log = []logEntry{logEntry{command: nil, term: 0}}
	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.state = nodeStatFlower
	// 初始化选举超时（150-300ms的随机值）
	rf.electionTimeout = time.Duration(150+rand.Intn(150)) * time.Millisecond
	rf.lastHeardFromLeader = time.Now()
	rf.readPersist(persister.ReadRaftState())

	go rf.ticker()
	go rf.applier()
	return
}

// 用于选举超时参加竞选
func (rf *Raft) ticker() {

}

// 用于把command应用到状态机
func (rf *Raft) applier() {

}

// 保存状态到持久化存储
func (rf *Raft) persist() {
	// 1. 将currentTerm, votedFor, log编码为字节数组
	// 2. 调用rf.persister.SaveRaftState(data)
}

// 从持久化存储读取状态
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 {
		return
	}
	// 1. 解码字节数组
	// 2. 恢复currentTerm, votedFor, log
}

func (rf *Raft) Start() {

}

func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()         // 加锁，确保并发安全
	defer rf.mu.Unlock() // 函数结束时自动解锁

	term = rf.currentTerm
	isLeader = rf.state == nodeStatLeader

	return term, isLeader
}
