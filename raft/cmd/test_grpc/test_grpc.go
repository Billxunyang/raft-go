// test_grpc.go
package main

import (
	"fmt"
	pb "raft-go/raft/raftpb"
)

func main() {
	// 如果能编译通过，说明生成成功
	args := &pb.RequestVoteArgs{
		Term:         1,
		CandidateId:  1,
		LastLogIndex: 0,
		LastLogTerm:  0,
	}

	fmt.Printf("gRPC 代码生成成功！可以使用 %v\n", args)
}
