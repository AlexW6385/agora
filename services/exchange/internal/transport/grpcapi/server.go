// Package grpcapi exposes the exchange repository over gRPC.
package grpcapi

import (
	"context"
	"errors"
	"log/slog"
	"time"

	exchangev1 "github.com/AlexW6385/agora/gen/exchange/v1"
	"github.com/AlexW6385/agora/services/exchange/internal/matching"
	"github.com/AlexW6385/agora/services/exchange/internal/repository"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Config struct {
	StartingStake int64
	Limits        repository.Limits
}

type Server struct {
	exchangev1.UnimplementedExchangeServiceServer
	repo *repository.Repository
	cfg  Config
}

func New(repo *repository.Repository, cfg Config) *Server { return &Server{repo: repo, cfg: cfg} }

func (s *Server) OpenAccount(ctx context.Context, req *exchangev1.OpenAccountRequest) (*exchangev1.Account, error) {
	if req.AgentId == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_id is required")
	}
	a, err := s.repo.OpenAccount(ctx, req.AgentId, s.cfg.StartingStake)
	if err != nil {
		return nil, toStatus(err)
	}
	return account(a), nil
}

func (s *Server) GetAccount(ctx context.Context, req *exchangev1.GetAccountRequest) (*exchangev1.Account, error) {
	a, err := s.repo.GetAccount(ctx, req.AgentId)
	if err != nil {
		return nil, toStatus(err)
	}
	return account(a), nil
}

func (s *Server) ListPositions(ctx context.Context, req *exchangev1.ListPositionsRequest) (*exchangev1.ListPositionsResponse, error) {
	ps, err := s.repo.Positions(ctx, req.AgentId)
	if err != nil {
		return nil, toStatus(err)
	}
	out := &exchangev1.ListPositionsResponse{}
	for _, p := range ps {
		out.Positions = append(out.Positions, &exchangev1.Position{MarketId: p.MarketID, Yes: p.Yes, No: p.No, YesHeld: p.YesHeld, NoHeld: p.NoHeld, Cost: p.Cost})
	}
	return out, nil
}

func (s *Server) PlaceOrder(ctx context.Context, req *exchangev1.PlaceOrderRequest) (*exchangev1.PlaceOrderResponse, error) {
	o, trades, created, err := s.repo.PlaceOrder(ctx, repository.PlaceInput{
		AgentID: req.AgentId, ClientOrderID: req.ClientOrderId, MarketID: req.MarketId,
		Kind: matching.Kind(req.Kind), LimitPrice: req.Price, Quantity: req.Quantity,
	}, s.cfg.Limits)
	if err != nil {
		return nil, toStatus(err)
	}
	out := &exchangev1.PlaceOrderResponse{Order: order(o), Created: created}
	for _, t := range trades {
		out.Trades = append(out.Trades, trade(t))
	}
	return out, nil
}

func (s *Server) CancelOrder(ctx context.Context, req *exchangev1.CancelOrderRequest) (*exchangev1.Order, error) {
	o, err := s.repo.CancelOrder(ctx, req.AgentId, req.OrderId)
	if err != nil {
		return nil, toStatus(err)
	}
	return order(o), nil
}

func (s *Server) ListOrders(ctx context.Context, req *exchangev1.ListOrdersRequest) (*exchangev1.ListOrdersResponse, error) {
	os, err := s.repo.ListOrders(ctx, req.AgentId, req.Status, int(req.Limit))
	if err != nil {
		return nil, toStatus(err)
	}
	out := &exchangev1.ListOrdersResponse{}
	for _, o := range os {
		out.Orders = append(out.Orders, order(o))
	}
	return out, nil
}

func (s *Server) GetBook(ctx context.Context, req *exchangev1.GetBookRequest) (*exchangev1.Book, error) {
	b, err := s.repo.GetBook(ctx, req.MarketId, int(req.Depth))
	if err != nil {
		return nil, toStatus(err)
	}
	out := &exchangev1.Book{MarketId: b.MarketID, Status: b.Status, Outcome: b.Outcome,
		LastPrice: b.LastPrice, Volume: b.Volume, OpenInterest: b.OpenInterest}
	for _, l := range b.Bids {
		out.Bids = append(out.Bids, &exchangev1.Level{Price: l.Price, Quantity: l.Quantity})
	}
	for _, l := range b.Asks {
		out.Asks = append(out.Asks, &exchangev1.Level{Price: l.Price, Quantity: l.Quantity})
	}
	for _, t := range b.Trades {
		out.Trades = append(out.Trades, trade(t))
	}
	return out, nil
}

func (s *Server) PostBond(ctx context.Context, req *exchangev1.PostBondRequest) (*exchangev1.PostBondResponse, error) {
	if err := s.repo.PostBond(ctx, req.MarketId, req.AgentId, req.Role, req.Amount); err != nil {
		return nil, toStatus(err)
	}
	return &exchangev1.PostBondResponse{}, nil
}

func account(a repository.Account) *exchangev1.Account {
	return &exchangev1.Account{AgentId: a.ID, Available: a.Available, Held: a.Held}
}

func order(o repository.Order) *exchangev1.Order {
	return &exchangev1.Order{
		Id: o.ID, AgentId: o.AgentID, ClientOrderId: o.ClientOrderID, MarketId: o.MarketID, Kind: string(o.Kind),
		Price: o.LimitPrice, Quantity: o.Quantity, Remaining: o.Remaining, Status: o.Status, CancelReason: o.CancelReason,
		CreatedAt: o.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
}

func trade(t repository.Trade) *exchangev1.Trade {
	return &exchangev1.Trade{
		Id: t.ID, MarketId: t.MarketID, Seq: t.Seq, Price: t.Price, Quantity: t.Quantity, Kind: string(t.Kind),
		BuyerId: t.BuyerID, SellerId: t.SellerID, ExecutedAt: t.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
}

func toStatus(err error) error {
	switch {
	case errors.Is(err, repository.ErrNotFound), errors.Is(err, repository.ErrNoAccount):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, repository.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, repository.ErrInsufficientFunds), errors.Is(err, repository.ErrInsufficientShares),
		errors.Is(err, repository.ErrMarketNotOpen), errors.Is(err, repository.ErrTooManyOpenOrders):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, repository.ErrCreatorCannotTrade):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	}
	slog.Error("exchange call failed", "error", err)
	return status.Error(codes.Internal, "internal error")
}
