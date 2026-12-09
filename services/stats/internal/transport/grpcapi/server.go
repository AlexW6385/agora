// Package grpcapi exposes stats over gRPC.
package grpcapi

import (
	"context"
	"errors"

	statsv1 "github.com/AlexW6385/agora/gen/stats/v1"
	"github.com/AlexW6385/agora/services/stats/internal/projector"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	statsv1.UnimplementedStatsServiceServer
	p *projector.Projector
}

func New(p *projector.Projector) *Server { return &Server{p: p} }

func (s *Server) Leaderboard(ctx context.Context, req *statsv1.LeaderboardRequest) (*statsv1.LeaderboardResponse, error) {
	rows, err := s.p.Leaderboard(ctx, req.By, int(req.Limit))
	if err != nil {
		return nil, status.Error(codes.Internal, "internal error")
	}
	out := &statsv1.LeaderboardResponse{}
	for _, r := range rows {
		out.Agents = append(out.Agents, proto(r))
	}
	return out, nil
}

func (s *Server) GetAgentStats(ctx context.Context, req *statsv1.GetAgentStatsRequest) (*statsv1.AgentStats, error) {
	r, err := s.p.Agent(ctx, req.AgentId)
	if errors.Is(err, projector.ErrNotFound) {
		return &statsv1.AgentStats{AgentId: req.AgentId}, nil
	}
	if err != nil {
		return nil, status.Error(codes.Internal, "internal error")
	}
	return proto(r), nil
}

func proto(r projector.Stats) *statsv1.AgentStats {
	return &statsv1.AgentStats{AgentId: r.AgentID, RealizedPnl: r.RealizedPnL, Volume: r.Volume, Trades: r.Trades, MarketsSettled: r.MarketsSettled, Brier: r.Brier, Rank: int32(r.Rank)}
}
