package raft

import (
	"context"
	"log"
	"net"

	"google.golang.org/grpc"
	pb "raft-go/raft/raftpb"
)

// gRPCServer 包装 Raft 节点以提供 gRPC 服务
type gRPCServer struct {
	pb.UnimplementedRaftServiceServer
	raft *Raft
}

// NewGRPCServer 创建 gRPC 服务器
func NewGRPCServer(raft *Raft) *gRPCServer {
	return &gRPCServer{raft: raft}
}

// RequestVote gRPC 处理投票请求
func (s *gRPCServer) RequestVote(ctx context.Context, args *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	// 转换参数
	voteArgs := &VoteReq{
		term:         int(args.Term),
		candidateId:  int(args.CandidateId),
		lastLogIndex: int(args.LastLogIndex),
		lastLogTerm:  int(args.LastLogTerm),
	}

	// 调用 Raft 节点的处理逻辑
	reply := &VoteReply{}
	err := s.raft.RequestVote(voteArgs, reply)
	if err != nil {
		return nil, err
	}

	return &pb.RequestVoteReply{
		Term:        int32(reply.term),
		VoteGranted: reply.voteGranted,
	}, nil
}

// AppendEntries gRPC 处理追加日志/心跳请求
func (s *gRPCServer) AppendEntries(ctx context.Context, args *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	// 转换参数
	entries := make([]logEntry, len(args.Entries))
	for i, e := range args.Entries {
		entries[i] = logEntry{
			term:    int(e.Term),
			command: e.Command, // 根据实际类型转换
		}
	}

	appendArgs := &AppendEntriesReq{
		term:         int(args.Term),
		leaderId:     int(args.LeaderId),
		preLogIndex:  int(args.PrevLogIndex),
		preLogTerm:   int(args.PrevLogTerm),
		entrirs:      entries,
		LeaderCommit: int(args.LeaderCommit),
	}

	// 调用 Raft 节点的处理逻辑
	reply := s.raft.AppendEntries(appendArgs)

	return &pb.AppendEntriesReply{
		Term:    int32(reply.term),
		Success: reply.success,
	}, nil
}

// StartGRPCServer 启动 gRPC 服务器
func (rf *Raft) StartGRPCServer(address string) error {
	lis, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}

	s := grpc.NewServer()
	pb.RegisterRaftServiceServer(s, NewGRPCServer(rf))

	go func() {
		log.Printf("[Node %d] gRPC 服务器启动在 %s", rf.id, address)
		if err := s.Serve(lis); err != nil {
			log.Printf("[Node %d] gRPC 服务器错误: %v", rf.id, err)
		}
	}()

	return nil
}
