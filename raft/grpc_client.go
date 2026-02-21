package raft

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	pb "raft-go/raft/raftpb"
)

// GRPCClient 封装 gRPC 客户端连接
type GRPCClient struct {
	id      int
	address string
	conn    *grpc.ClientConn
	client  pb.RaftServiceClient
	mu      sync.RWMutex
}

// GRPCClientPool 管理所有 gRPC 客户端连接
type GRPCClientPool struct {
	mu        sync.RWMutex
	clients   map[int]*GRPCClient // peerID -> client
	addresses map[int]string      // peerID -> address
}

func NewGRPCClientPool() *GRPCClientPool {
	return &GRPCClientPool{
		clients:   make(map[int]*GRPCClient),
		addresses: make(map[int]string),
	}
}

// AddPeer 添加对等节点
func (p *GRPCClientPool) AddPeer(id int, address string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.addresses[id] = address
}

// GetClient 获取或创建 gRPC 客户端连接
func (p *GRPCClientPool) GetClient(id int) (pb.RaftServiceClient, error) {
	p.mu.RLock()
	client, exists := p.clients[id]
	p.mu.RUnlock()

	if exists && client != nil && client.conn != nil {
		return client.client, nil
	}

	// 创建新连接
	p.mu.Lock()
	defer p.mu.Unlock()

	address, ok := p.addresses[id]
	if !ok {
		return nil, ErrPeerNotFound
	}

	// 建立连接
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, address,
		grpc.WithInsecure(),
		grpc.WithBlock(),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))

	if err != nil {
		return nil, err
	}

	client = &GRPCClient{
		id:      id,
		address: address,
		conn:    conn,
		client:  pb.NewRaftServiceClient(conn),
	}

	p.clients[id] = client
	return client.client, nil
}

// SendRequestVote 发送投票请求
func (p *GRPCClientPool) SendRequestVote(to int, args *VoteReq) (*VoteReply, error) {
	client, err := p.GetClient(to)
	if err != nil {
		log.Printf("[Node] 无法连接到节点 %d: %v", to, err)
		return &VoteReply{
			term:        0,
			voteGranted: false,
		}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	pbArgs := &pb.RequestVoteArgs{
		Term:         int32(args.term),
		CandidateId:  int32(args.candidateId),
		LastLogIndex: int32(args.lastLogIndex),
		LastLogTerm:  int32(args.lastLogTerm),
	}

	reply, err := client.RequestVote(ctx, pbArgs)
	if err != nil {
		log.Printf("[Node] 向节点 %d 发送投票请求失败: %v", to, err)
		return &VoteReply{
			term:        0,
			voteGranted: false,
		}, nil
	}

	return &VoteReply{
		term:        int(reply.Term),
		voteGranted: reply.VoteGranted,
	}, nil
}

// SendAppendEntries 发送追加日志/心跳请求
func (p *GRPCClientPool) SendAppendEntries(to int, args *AppendEntriesReq) (*AppendEntriesReply, error) {
	client, err := p.GetClient(to)
	if err != nil {
		log.Printf("[Node] 无法连接到节点 %d: %v", to, err)
		return &AppendEntriesReply{
			term:    0,
			success: false,
		}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	// 转换日志条目
	pbEntries := make([]*pb.LogEntry, len(args.entrirs))
	for i, entry := range args.entrirs {
		// 注意：这里需要根据您的 logEntry 结构调整
		pbEntries[i] = &pb.LogEntry{
			Term:    int32(entry.term),
			Command: []byte{}, // 根据实际类型转换
		}
	}

	pbArgs := &pb.AppendEntriesArgs{
		Term:         int32(args.term),
		LeaderId:     int32(args.leaderId),
		PrevLogIndex: int32(args.preLogIndex),
		PrevLogTerm:  int32(args.preLogTerm),
		Entries:      pbEntries,
		LeaderCommit: int32(args.LeaderCommit),
	}

	reply, err := client.AppendEntries(ctx, pbArgs)
	if err != nil {
		log.Printf("[Node] 向节点 %d 发送 AppendEntries 失败: %v", to, err)
		return &AppendEntriesReply{
			term:    0,
			success: false,
		}, nil
	}

	return &AppendEntriesReply{
		term:    int(reply.Term),
		success: reply.Success,
	}, nil
}

// Close 关闭所有连接
func (p *GRPCClientPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, client := range p.clients {
		if client.conn != nil {
			client.conn.Close()
		}
	}
}

var ErrPeerNotFound = errors.New("peer not found")
