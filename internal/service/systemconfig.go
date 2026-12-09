package service

import (
	"context"

	"github.com/pkg/errors"

	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/internal/messaging/outbox"
	"github.com/ntdat104/go-template/internal/repository"
	"github.com/ntdat104/go-template/internal/repository/db"
	"github.com/ntdat104/go-template/pkg/idgen"
)

type SystemConfigService struct {
	store  *repository.Store
	outbox *outbox.Service
}

func NewSystemConfigService(store *repository.Store, ob *outbox.Service) *SystemConfigService {
	return &SystemConfigService{store: store, outbox: ob}
}

func (s *SystemConfigService) List(ctx context.Context) ([]db.SystemConfiguration, error) {
	return s.store.ListSystemConfigurations(ctx)
}

type CreateSystemConfigInput struct {
	Name  *string
	Value *string
}

func (s *SystemConfigService) Create(ctx context.Context, in CreateSystemConfigInput) (db.SystemConfiguration, error) {
	var created db.SystemConfiguration
	err := s.store.InTx(ctx, func(ctx context.Context, tx *repository.Tx) error {
		var err error
		created, err = tx.CreateSystemConfiguration(ctx, db.CreateSystemConfigurationParams{
			Code:  idgen.New(),
			Name:  in.Name,
			Value: in.Value,
			Actor: domain.SystemActor,
		})
		if err != nil {
			return errors.Wrap(err, "create system configuration")
		}
		_, err = s.outbox.Enqueue(ctx, tx, outbox.Event{
			AggregateCode: created.Code,
			AggregateType: domain.AggregateSystemConfiguration,
			Topic:         domain.TopicTemplateEvents,
			Type:          domain.EventSystemConfigurationCreated,
			Payload:       created,
		})
		return err
	})
	return created, err
}
