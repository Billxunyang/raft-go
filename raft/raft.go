package raft

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"time"
)

type NodeStat int

// 节点的三个状态
const (
	Flower NodeStat = iota
	Candidate
	Leader
)

// Persistent state on all servers:
// (Updated on stable storage before responding to RPCs)
// currentTerm latest term server has seen (initialized to 0
// on first boot, increases monotonically)
// votedFor candidateId that received vote in current
// term (or null if none)
// log[] log entries; each entry contains command
// for state machine, and term when entry
// was received by leader (first index is 1)
// Volatile state on all servers:
// commitIndex index of highest log entry known to be
// committed (initialized to 0, increases
// monotonically)
// lastApplied index of highest log entry applied to state
// machine (initialized to 0, increases
// monotonically)
// Volatile state on leaders:
// (Reinitialized after election)
// nextIndex[] for each server, index of the next log entry
// to send to that server (initialized to leader
// last log index + 1)
// matchIndex[] for each server, index of highest log entry
// known to be replicated on server
// (initialized to 0, increases monotonically)
type Raft struct {
	// 服务器当前任期（在服务器首次启动初始化为0，单调递增）
	currentTerm int
	// 投票投给了谁
	votedFor int
	// 日志条目；每个条目包含了用于状态机的命令，以及领导人接收到该条目时的任期（初始索引为1）
	log []logEntry

	//容易丢失的状态
	// 已知已提交的最高的日志条目的索引（初始值为0，单调递增）
	commitIndex int
	// 已经被应用到状态机的最高的日志条目的索引（初始值为0，单调递增） 所谓状态机就是执行这些个日志命令的机器
	lastApplied int

	//leader上的维护的状态
	// 对于每一台服务器，发送到该服务器的下一个日志条目的索引（初始值为领导人最后的日志条目的索引+1）
	// 这个数组索引下表表示的时对应的第几台服务器 值是logIndex
	nextIndex []int
	// 对于每一台服务器，已知的已经复制到该服务器的最高日志条目的索引（初始值为0，单调递增）
	matchIndex    []int
	electionTimer *time.Timer
	// 标记下自己
	id      int
	peerIds []int
	//
	raftStat NodeStat
	peerNode map[int]*Raft
}

type logEntry struct {
	Command interface{}
	term    int
	index   int
}

// Invoked by candidates to gather votes (§5.2).
// Arguments:
// term candidate’s term
// candidateId candidate requesting vote
// lastLogIndex index of candidate’s last log entry (§5.4)
// lastLogTerm term of candidate’s last log entry (§5.4)
// Results:
// term currentTerm, for candidate to update itself
// voteGranted true means candidate received vote
// Receiver implementation:
// 1. Reply false if term < currentTerm (§5.1)
// 2. If votedFor is null or candidateId, and candidate’s log is at
// least as up-to-date as receiver’s log, grant vote (§5.2, §5.4)
// VoteReq candidate 向 flower 发送投票请求
type VoteReq struct {
	// 发送当前的任期
	term int
	// 候选人id
	candidateId int
	// 本地最后一条日志的索引
	lastLogIndex int
	// 本地最后一条日志的任期
	lastLogTerm int
}

// VoteReply 响应投票
type VoteReply struct {
	term        int
	voteGranted bool
}

func testElect() {
	raftNodes := make([]*Raft, 0)
	for i := 0; i < 5; i++ {
		node := &Raft{
			id:            i,
			electionTimer: getElectTimer(),
		}
		raftNodes = append(raftNodes, node)
	}
	for _, node := range raftNodes {
		node.startElectTimer()
	}
}

func getElectTimer() *time.Timer {
	// 创建新的随机数生成器
	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	// 生成150-300ms的随机超时
	randomMs := r.Intn(151) + 150 // 150-300
	timeout := time.Duration(randomMs) * time.Millisecond

	fmt.Printf("生成的超时时间: %v\n", timeout)
	return time.NewTimer(timeout)

}

func (r *Raft) startElectTimer() {
	r.electionTimer = getElectTimer()
	go func() {
		<-r.electionTimer.C
		r.handlerElectTimeout()
	}()
}

func (r *Raft) persistToFile([]byte) {

}

// electVote 倒计时到了，发起竞选开始拉选票
func (r *Raft) handlerElectTimeout() {
	r.currentTerm++
	r.votedFor = r.id
	persistData, err := json.Marshal(r)
	if err != nil {
		fmt.Println("json err ", err)
	}
	r.persistToFile(persistData)
	r.raftStat = Candidate
	logLen := len(r.log)
	lastTerm := 0
	if logLen > 0 {
		lastTerm = r.log[logLen-1].term
	}
	req := &VoteReq{
		term:         r.currentTerm,
		candidateId:  r.id,
		lastLogIndex: len(r.log),
		lastLogTerm:  lastTerm,
	}
	voteNum := 1
	// 发送rpc请求到各个节点
	for _, id := range r.peerIds {
		//发送请求给各个

		peerNode, ok := r.peerNode[id]
		if ok {
			reply := peerNode.dealWithVote(req)
			if reply.voteGranted {
				voteNum++
			}
		}
	}
	if voteNum > len(r.peerIds) {
		r.raftStat = Leader
	} else {
		//  竞选失败从新开始倒计时
		r.electionTimer = getElectTimer()
	}

}

// 第一步判断任期，任期小于请求投票的竞选
func (r *Raft) dealWithVote(req *VoteReq) (reply *VoteReply) {
	reply = &VoteReply{term: r.currentTerm}
	//    // 规则1：任期小于当前任期 → 拒绝
	//    // 发现更高任期 → 退位为Follower
	if req.term > r.currentTerm {
		r.currentTerm = req.term
		r.votedFor = -1
		r.raftStat = Flower
	}
	//    // 规则2：检查是否已投票（每任期仅投一票）
	if r.votedFor != -1 && r.votedFor != req.candidateId {
		return
	}
	// 日志新旧检查（最后日志任期和索引）
	lastLogIndex := len(r.log)
	lastLogTerm := 0
	if lastLogIndex > 0 {
		lastLogTerm = r.log[lastLogIndex-1].term
	}
	if req.lastLogTerm < lastLogTerm ||
		(req.lastLogTerm == lastLogTerm && req.lastLogIndex < lastLogIndex) {
		return // 日志不够新 → 拒绝
	}
	// 通过检查 → 投票
	r.votedFor = req.candidateId
	reply.voteGranted = true
	return
}

func rpcRequest() {

}
