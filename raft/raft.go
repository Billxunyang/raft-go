package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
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
	// RequestVote 发起投票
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
	// 节点配置
	// 修改1: peers 改为存储其他节点的ID (int)，而不是地址(string)
	peers []int
	// 修改2: 增加对内存网络的引用
	network *MemoryNetwork
	// 应用到状态机要保持顺序
	applyCh chan ApplyMsg
	// 优雅的关闭标记位
	dead int32
	// 持久化器
	persister Persister
	// 选举超时
	electionTimeout     time.Duration
	lastHeardFromLeader time.Time // 上次收到合法心跳的时间 其实还有一种情况就是自身变成candidate时，也要重置这个值(主要用于flow/candidate能否发起竞选使用的)
	lastBroadcastTime   time.Time // 记录上一次leader发送广播的时间，用于记录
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

func Make(id int, peers []int, network *MemoryNetwork, persister Persister, applyCh chan ApplyMsg) (rf *Raft) {
	rf = &Raft{
		id:        id,
		peers:     peers,
		network:   network, // 保存网络引用
		persister: persister,
		applyCh:   applyCh,
		mu:        &sync.Mutex{},
	}
	// 将自己注册到网络，这样别人能找到我
	network.Register(rf)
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
	// 初始化没人是leader
	rf.lastBroadcastTime = time.Time{}
	rf.readPersist(persister.ReadRaftState())

	go rf.ticker()
	go rf.applier()
	return
}

// 用于选举超时参加竞选
//1.  以固定间隔（例如10-50ms）唤醒并检查。
//2.  如果节点身份是 Follower 或 Candidate，且自上次收到合法RPC（lastHeardFromLeader）以来的时间已超过随机化的 electionTimeout，则触发 becomeCandidate()。
//3.  如果节点身份是 Leader，则定期（例如每 heartbeatInterval，如100ms）调用 broadcastHeartbeat() 发送空日志的 AppendEntries RPC。

func (rf *Raft) ticker() {
	for !rf.killed() {
		time.Sleep(time.Duration(10+rand.Intn(40)) * time.Millisecond)
		rf.mu.Lock()
		// 如果是leader判断下是不是该发心跳了
		if rf.state == nodeStatLeader {
			elapsedTime := time.Since(rf.lastBroadcastTime)
			//调用 broadcastHeartbeat() 发送空日志的 AppendEntries RPC
			heartBeatInterval := time.Millisecond * 100
			if elapsedTime > heartBeatInterval {
				rf.broadcastHeartbeat()
				// 避免连续触发心跳
				rf.lastBroadcastTime = time.Now()
			}
		}
		// 如果是非leader判断下，是不是以及选举超时了可以成为竞选者了
		if rf.state == nodeStatFlower || rf.state == nodeStatCandidate {
			elapsedTime := time.Since(rf.lastHeardFromLeader)
			if elapsedTime > rf.electionTimeout {
				rf.startElection()
				// 避免连续触发选举
				rf.lastHeardFromLeader = time.Now()
			}

		}
		rf.mu.Unlock()
	}
}

// broadcastHeartbeat 发送心跳
func (rf *Raft) broadcastHeartbeat() {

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

// killed 用于检查该节点是否已被标记为停止（测试用）
func (rf *Raft) killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

// becomeFlower 成为Flower
// 重置 votedFor，更新 currentTerm（如果参数任期更高）
// ，并重置选举计时器。这是所有节点发现更高任期时的默认归宿。
func (rf *Raft) becomeFlower(term int) {
	rf.state = nodeStatFlower
	if term > rf.currentTerm {
		rf.currentTerm = term
	}
	rf.voteFor = -1
	rf.lastHeardFromLeader = time.Now()
	fmt.Printf("[Node %d] 成为跟随者，任期 %d\n", rf.id, term)
}

// becomeCandidate 成为Candidate
// 递增 currentTerm，
// 给自己投票（votedFor = me），
// 重置选举计时器，并立即发起一轮 RequestVote RPC 拉票。
func (rf *Raft) becomeCandidate(args *VoteReq) {
	rf.currentTerm++
	rf.voteFor = rf.id
	rf.lastHeardFromLeader = time.Now()
	reply := &VoteReply{}
	rf.RequestVote(args, reply)
}

// becomeLeader 成为leader
// 初始化领导人专属的 nextIndex[] 和 matchIndex[] 数组，
// 并立即广播一轮心跳以宣示主权，巩固地位。
func (rf *Raft) becomeLeader() {
	rf.state = nodeStatLeader
	rf.lastBroadcastTime = time.Now() // 初始化心跳计时
	// 初始化领导人状态 这个是算法原文交代的
	lastLogIndex := len(rf.log) - 1
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))

	//导人针对每一个跟随者维护了一个 nextIndex，这表示下一个需要发送给跟随者的日志条目的索引地址。
	//当一个领导人刚获得权力的时候，他初始化所有的 nextIndex 值为自己的最后一条日志的 index 加 1（图 7 中的 11）
	//。如果一个跟随者的日志和领导人不一致，那么在下一次的附加日志 RPC 时的一致性检查就会失败。在被跟随者拒绝之后，领导人就会减小 nextIndex 值并进行重试。
	//最终 nextIndex 会在某个位置使得领导人和跟随者的日志达成一致。
	//当这种情况发生，附加日志 RPC 就会成功，这时就会把跟随者冲突的日志条目全部删除并且加上领导人的日志。
	//一旦附加日志 RPC 成功，那么跟随者的日志就会和领导人保持一致，并且在接下来的任期里一直继续保持。
	for i := range rf.nextIndex {
		rf.nextIndex[i] = lastLogIndex + 1
		rf.matchIndex[i] = 0
	}
	fmt.Printf("[Node %d] 成为领导者，任期 %d\n", rf.id, rf.currentTerm)
	go rf.broadcastHeartbeat()

}

// startElection 发起选举
// 1.  遍历所有 peer，为每个节点异步调用 sendRequestVote。
//
//  2. 维护一个票数计数器，自己的一票先算上。
//
//  3. 对于每个成功回复：
//     ▪ 如果回复中包含更高的任期，立即退位为 becomeFollower，并终止选举。
//
//     ▪ 如果获得选票 (voteGranted)，则增加票数。
//
//  4. 即时检查：一旦累计票数超过半数 (votes > len(rf.peers)/2)，立即宣布胜利，调用 becomeLeader()。
//
//  5. 处理平局与超时：如果选举超时（通过 ticker 检测到依然为 Candidate 且超时），则递增任期，发起新一轮选举。
func (rf *Raft) startElection() {
	rf.mu.Lock()

	// 1. 转换为候选人状态
	rf.state = nodeStatCandidate
	// 2. 增加自己的任期号
	rf.currentTerm++
	// 3. 给自己投票
	rf.voteFor = rf.id
	// 4. 重置选举计时器（给自己一个新的超时期限）
	rf.lastHeardFromLeader = time.Now()
	// 5. （可选）为这次选举重新随机化超时时间
	rf.electionTimeout = time.Duration(150+rand.Intn(151)) * time.Millisecond

	// 准备投票请求参数
	lastLogIndex := len(rf.log) - 1
	lastLogTerm := 0
	if lastLogIndex >= 0 {
		lastLogTerm = rf.log[lastLogIndex].term
	}

	args := &VoteReq{
		term:         rf.currentTerm,
		candidateId:  rf.id,
		lastLogIndex: lastLogIndex,
		lastLogTerm:  lastLogTerm,
	}

	// 投票计数：从自己这一票开始
	votesReceived := 1
	// 计算“大多数”： (节点总数 / 2) + 1
	majorityNeeded := (len(rf.peers) / 2) + 1

	rf.mu.Unlock() // 释放锁，准备并发请求

	// 6. 并行地向所有其他服务器发送 RequestVote RPC
	for _, peerId := range rf.peers {
		if peerId == rf.id {
			continue // 跳过自己
		}

		go func(targetId int) { // 为每个peer启动一个goroutine
			// 通过内存网络找到目标节点
			targetNode := rf.network.GetNode(targetId)
			if targetNode == nil {
				return // 节点不存在（测试中一般不会发生）
			}

			// 调用目标节点的 RequestVote 方法（模拟发送RPC）
			reply := &VoteReply{}
			targetNode.RequestVote(args, reply) // 这个调用是同步的，但在独立的goroutine中

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// 检查收到回复时，自己是否还是候选人，并且任期是否匹配
			if rf.state != nodeStatCandidate || rf.currentTerm != args.term {
				return // 状态已改变，忽略此回复
			}

			// 如果回复中包含更高的任期，立即转变为追随者
			if reply.term > rf.currentTerm {
				rf.becomeFlower(reply.term)
				return
			}

			// 如果获得了选票
			if reply.voteGranted {
				votesReceived++
				// 如果已经获得了大多数选票，并且自己还是候选人，则成为领导人
				if votesReceived >= majorityNeeded && rf.state == nodeStatCandidate {
					rf.becomeLeader()
				}
			}
		}(peerId)
	}
}

// RequestVote 发起投票
// 1.  任期检查：如果 args.Term < rf.currentTerm，立即回复 false。
//  2. 任期更新：如果 args.Term > rf.currentTerm，节点必须首先 becomeFollower(args.Term)，然后继续后续判断。
//  3. 投票承诺：如果 rf.votedFor 不为空且不等于 args.CandidateId，则拒绝投票。
//  4. 日志新旧比较（选举限制）：这是最难也是最重要的规则。仅当候选人日志至少和自己的一样新时才能投票。比较逻辑：先比较最后一条日志的任期号 (lastLogTerm)，任期号大的更新；任期号相同时，索引 (lastLogIndex) 更大的更新。
//
// 注意：方法签名需要修改，reply 应该作为指针参数传入
func (rf *Raft) RequestVote(args *VoteReq, reply *VoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 初始化回复
	reply.term = rf.currentTerm
	reply.voteGranted = false

	// 规则 1：如果候选人的任期小于当前任期，拒绝投票
	if args.term < rf.currentTerm {
		return nil
	}

	// 如果候选人的任期大于当前任期，更新任期并转为追随者
	if args.term > rf.currentTerm {
		rf.becomeFlower(args.term) // 这个方法会更新 currentTerm
		// 成为Follower后，继续下面的检查
	}

	// 规则 2：如果 votedFor 为空（-1）或者是 candidateId，并且候选人的日志至少和自己一样新，则投票
	if rf.voteFor == -1 || rf.voteFor == args.candidateId {
		// 判断“日志至少一样新”（规则 3）
		lastLogIndex := len(rf.log) - 1
		lastLogTerm := 0
		if lastLogIndex >= 0 {
			lastLogTerm = rf.log[lastLogIndex].term
		}

		// 比较逻辑：1. 比较最后日志的任期；2. 任期相同则比较索引
		if args.lastLogTerm > lastLogTerm ||
			(args.lastLogTerm == lastLogTerm && args.lastLogIndex >= lastLogIndex) {
			// 通过所有检查，授予投票
			rf.voteFor = args.candidateId
			rf.lastHeardFromLeader = time.Now() // 重置选举超时计时器
			reply.voteGranted = true
			fmt.Printf("[Node %d] 在任期 %d 投票给节点 %d\n", rf.id, rf.currentTerm, args.candidateId)
		}
	}

	return nil
}

// 先比较最后一条日志的任期号 (lastLogTerm)，任期号大的更新；任期号相同时，索引 (lastLogIndex) 更大的更新。
func (rf *Raft) IsNew(lastLogTerm, lastLogIndex int) bool {
	if lastLogTerm > rf.currentTerm {
		return true
	}
	if lastLogTerm == rf.currentTerm && lastLogIndex > lastLogIndex {
		return true
	}
	return false
}

// AppendEntries 追加日志也用于同步
func (rf *Raft) AppendEntries(req *AppendEntriesReq) (reply *AppendEntriesReply) {
	return
}
