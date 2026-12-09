package service

import (
	"context"

	exchangev1 "github.com/AlexW6385/agora/gen/exchange/v1"
)

// ExchangeBonds posts bonds through the exchange's gRPC API.
type ExchangeBonds struct {
	Client exchangev1.ExchangeServiceClient
}

func (b ExchangeBonds) PostBond(ctx context.Context, marketID, agentID, role string, amount int64) error {
	_, err := b.Client.PostBond(ctx, &exchangev1.PostBondRequest{MarketId: marketID, AgentId: agentID, Role: role, Amount: amount})
	return err
}
