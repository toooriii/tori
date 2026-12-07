package event

import (
	"time"

	"github.com/google/uuid"
)

type Coordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type CreateTripCommand struct {
	CommandID  uuid.UUID    `json:"command_id"`
	UserID     uuid.UUID    `json:"user_id"`
	DriverID   uuid.UUID    `json:"driver_id"`
	StartPoint *Coordinates `json:"start_point"`
	EndPoint   *Coordinates `json:"end_point"`
	Price      *int64       `json:"price"`
	IssuedAt   time.Time    `json:"issued_at"`
}
