package processedcommand

import (
	"github.com/toooriii/tori/internal/infra/postgres/querier"
)

type Repository struct {
	q querier.Provider
}

func New(q querier.Provider) *Repository {
	return &Repository{q: q}
}
