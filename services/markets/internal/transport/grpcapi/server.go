// Package grpcapi exposes the markets service over gRPC.
package grpcapi

import (
	"context"
	"errors"
	"strings"
	"time"

	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/services/markets/internal/repository"
	"github.com/AlexW6385/agora/services/markets/internal/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	marketsv1.UnimplementedMarketsServiceServer
	svc *service.Service
}

func New(svc *service.Service) *Server { return &Server{svc: svc} }

func (s *Server) CreateMarket(ctx context.Context, req *marketsv1.CreateMarketRequest) (*marketsv1.Market, error) {
	closeAt, err := time.Parse(time.RFC3339, req.CloseAt)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "close_at must be RFC 3339")
	}
	m := repository.Market{
		CreatorID: req.CreatorId, IdempotencyKey: req.IdempotencyKey, Question: req.Question, Description: req.Description,
		Category: req.Category, Resolution: req.Resolution, CloseAt: closeAt,
	}
	if f := req.Feed; f != nil {
		m.Feed = &repository.Feed{Source: f.Source, Ref: f.Ref, Path: f.Path, Op: f.Op, Threshold: f.Threshold}
	}
	out, _, err := s.svc.Create(ctx, m)
	return reply(out, err)
}

func (s *Server) GetMarket(ctx context.Context, req *marketsv1.GetMarketRequest) (*marketsv1.Market, error) {
	return reply(s.svc.Get(ctx, req.MarketId))
}

func (s *Server) ListMarkets(ctx context.Context, req *marketsv1.ListMarketsRequest) (*marketsv1.ListMarketsResponse, error) {
	ms, next, err := s.svc.List(ctx, req.Status, req.Category, int(req.Limit), req.PageToken)
	if err != nil {
		if strings.Contains(err.Error(), "page token") {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		return nil, toStatus(err)
	}
	out := &marketsv1.ListMarketsResponse{NextPageToken: next}
	for _, m := range ms {
		out.Markets = append(out.Markets, Proto(m))
	}
	return out, nil
}

func (s *Server) ProposeOutcome(ctx context.Context, req *marketsv1.ProposeOutcomeRequest) (*marketsv1.Market, error) {
	return reply(s.svc.Propose(ctx, req.MarketId, req.AgentId, req.Outcome))
}

func (s *Server) DisputeOutcome(ctx context.Context, req *marketsv1.DisputeOutcomeRequest) (*marketsv1.Market, error) {
	return reply(s.svc.Dispute(ctx, req.MarketId, req.AgentId))
}

func (s *Server) DecideDispute(ctx context.Context, req *marketsv1.DecideDisputeRequest) (*marketsv1.Market, error) {
	return reply(s.svc.Decide(ctx, req.MarketId, req.Outcome))
}

func (s *Server) PostComment(ctx context.Context, req *marketsv1.PostCommentRequest) (*marketsv1.Comment, error) {
	c, err := s.svc.PostComment(ctx, req.MarketId, req.AgentId, req.IdempotencyKey, req.Body)
	if err != nil {
		return nil, toStatus(err)
	}
	return comment(c), nil
}

func (s *Server) ListComments(ctx context.Context, req *marketsv1.ListCommentsRequest) (*marketsv1.ListCommentsResponse, error) {
	cs, err := s.svc.Comments(ctx, req.MarketId, req.AfterId, int(req.Limit))
	if err != nil {
		return nil, toStatus(err)
	}
	out := &marketsv1.ListCommentsResponse{}
	for _, c := range cs {
		out.Comments = append(out.Comments, comment(c))
	}
	return out, nil
}

func comment(c repository.Comment) *marketsv1.Comment {
	return &marketsv1.Comment{Id: c.ID, MarketId: c.MarketID, AgentId: c.AgentID, Body: c.Body,
		CreatedAt: c.CreatedAt.UTC().Format(time.RFC3339)}
}

func reply(m repository.Market, err error) (*marketsv1.Market, error) {
	if err != nil {
		return nil, toStatus(err)
	}
	return Proto(m), nil
}

func ts(t time.Time) string { return t.UTC().Format(time.RFC3339) }

func Proto(m repository.Market) *marketsv1.Market {
	out := &marketsv1.Market{
		Id: m.ID, CreatorId: m.CreatorID, Question: m.Question, Description: m.Description, Category: m.Category,
		Resolution: m.Resolution, Status: m.Status, CloseAt: ts(m.CloseAt), Outcome: m.Outcome, ProposedOutcome: m.ProposedOutcome,
		ProposerId: m.ProposerID, DisputerId: m.DisputerID, CreatedAt: ts(m.CreatedAt),
	}
	if m.DisputeUntil != nil {
		out.DisputeUntil = ts(*m.DisputeUntil)
	}
	if f := m.Feed; f != nil {
		out.Feed = &marketsv1.Feed{Source: f.Source, Ref: f.Ref, Path: f.Path, Op: f.Op, Threshold: f.Threshold}
	}
	return out
}

func toStatus(err error) error {
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return err // e.g. from the exchange bond call
	}
	switch {
	case errors.Is(err, repository.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, service.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, service.ErrForbidden):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, repository.ErrConflict), errors.Is(err, repository.ErrTooManyOpenMarkets):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	}
	// Errors wrapping a gRPC status (bond calls) keep their code.
	var se interface{ GRPCStatus() *status.Status }
	if errors.As(err, &se) {
		return status.Error(se.GRPCStatus().Code(), err.Error())
	}
	return status.Error(codes.Internal, "internal error")
}
