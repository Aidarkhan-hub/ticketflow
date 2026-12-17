// Package events описывает контракты событий и их кодирование.
//
// Формат на проводе (как у Confluent Schema Registry):
//
//	[0x00 magic][4 байта schema id, big-endian][Avro binary]
//
// Почему Avro, а не JSON:
//   - компактно: в бинарных данных нет имён полей, только значения;
//   - строгая схема: producer не может отправить «битое» событие;
//   - эволюция схем: читатель декодирует сообщение по схеме писателя
//     (id лежит в заголовке), поэтому старые и новые версии сосуществуют.
package events

import (
	"embed"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/hamba/avro/v2"
)

// Топики Kafka.
const (
	TopicBooking = "booking.events"
	TopicPayment = "payment.events"
)

// Типы событий (пишутся также в заголовок Kafka "event-type").
const (
	TypeBookingCreated   = "BookingCreated"
	TypeBookingConfirmed = "BookingConfirmed"
	TypeBookingCancelled = "BookingCancelled"
	TypePaymentSucceeded = "PaymentSucceeded"
	TypePaymentFailed    = "PaymentFailed"
)

type BookingCreated struct {
	MessageID   string   `avro:"message_id" json:"message_id"`
	OccurredAt  int64    `avro:"occurred_at" json:"occurred_at"`
	BookingID   string   `avro:"booking_id" json:"booking_id"`
	EventID     int64    `avro:"event_id" json:"event_id"`
	UserID      string   `avro:"user_id" json:"user_id"`
	SeatNos     []string `avro:"seat_nos" json:"seat_nos"`
	AmountCents int32    `avro:"amount_cents" json:"amount_cents"`
	Currency    string   `avro:"currency" json:"currency"`
	Channel     *string  `avro:"channel" json:"channel,omitempty"` // появилось в v2
}

type BookingConfirmed struct {
	MessageID  string   `avro:"message_id" json:"message_id"`
	OccurredAt int64    `avro:"occurred_at" json:"occurred_at"`
	BookingID  string   `avro:"booking_id" json:"booking_id"`
	EventID    int64    `avro:"event_id" json:"event_id"`
	UserID     string   `avro:"user_id" json:"user_id"`
	SeatNos    []string `avro:"seat_nos" json:"seat_nos"`
}

type BookingCancelled struct {
	MessageID  string   `avro:"message_id" json:"message_id"`
	OccurredAt int64    `avro:"occurred_at" json:"occurred_at"`
	BookingID  string   `avro:"booking_id" json:"booking_id"`
	EventID    int64    `avro:"event_id" json:"event_id"`
	UserID     string   `avro:"user_id" json:"user_id"`
	SeatNos    []string `avro:"seat_nos" json:"seat_nos"`
	Reason     string   `avro:"reason" json:"reason"`
	Refund     bool     `avro:"refund" json:"refund"`
}

type PaymentSucceeded struct {
	MessageID   string `avro:"message_id" json:"message_id"`
	OccurredAt  int64  `avro:"occurred_at" json:"occurred_at"`
	PaymentID   string `avro:"payment_id" json:"payment_id"`
	BookingID   string `avro:"booking_id" json:"booking_id"`
	EventID     int64  `avro:"event_id" json:"event_id"`
	AmountCents int32  `avro:"amount_cents" json:"amount_cents"`
}

type PaymentFailed struct {
	MessageID  string `avro:"message_id" json:"message_id"`
	OccurredAt int64  `avro:"occurred_at" json:"occurred_at"`
	PaymentID  string `avro:"payment_id" json:"payment_id"`
	BookingID  string `avro:"booking_id" json:"booking_id"`
	EventID    int64  `avro:"event_id" json:"event_id"`
	Reason     string `avro:"reason" json:"reason"`
}

//go:embed schemas/*.avsc
var schemaFS embed.FS

type schemaEntry struct {
	id        uint32
	eventType string
	schema    avro.Schema
	newValue  func() any
}

// Локальный «schema registry»: id → схема. В проде это был бы
// Confluent Schema Registry, но принцип тот же.
var (
	byID     = map[uint32]*schemaEntry{}
	latestID = map[string]uint32{} // тип события → id схемы, которой пишем
)

func register(id uint32, file, eventType string, newValue func() any) {
	raw, err := schemaFS.ReadFile("schemas/" + file)
	if err != nil {
		panic(err)
	}
	s, err := avro.Parse(string(raw))
	if err != nil {
		panic(fmt.Sprintf("parse %s: %v", file, err))
	}
	byID[id] = &schemaEntry{id: id, eventType: eventType, schema: s, newValue: newValue}
	if id > latestID[eventType] {
		latestID[eventType] = id
	}
}

func init() {
	register(1, "001_booking_created_v1.avsc", TypeBookingCreated, func() any { return &BookingCreated{} })
	register(2, "002_booking_confirmed_v1.avsc", TypeBookingConfirmed, func() any { return &BookingConfirmed{} })
	register(3, "003_booking_cancelled_v1.avsc", TypeBookingCancelled, func() any { return &BookingCancelled{} })
	register(4, "004_payment_succeeded_v1.avsc", TypePaymentSucceeded, func() any { return &PaymentSucceeded{} })
	register(5, "005_payment_failed_v1.avsc", TypePaymentFailed, func() any { return &PaymentFailed{} })
	// v2 BookingCreated: producer'ы пишут уже ей, но consumer'ы умеют читать и v1.
	register(6, "006_booking_created_v2.avsc", TypeBookingCreated, func() any { return &BookingCreated{} })
}

const magicByte = 0x00

var ErrUnknownSchema = errors.New("events: unknown schema id")

// Encode кодирует событие последней версией схемы для данного типа.
func Encode(eventType string, v any) ([]byte, error) {
	id, ok := latestID[eventType]
	if !ok {
		return nil, fmt.Errorf("events: no schema for %s", eventType)
	}
	return EncodeWithSchema(id, v)
}

// EncodeWithSchema кодирует событие конкретной версией схемы
// (используется в демо эволюции схем).
func EncodeWithSchema(id uint32, v any) ([]byte, error) {
	e, ok := byID[id]
	if !ok {
		return nil, ErrUnknownSchema
	}
	body, err := avro.Marshal(e.schema, v)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 5, 5+len(body))
	out[0] = magicByte
	binary.BigEndian.PutUint32(out[1:5], id)
	return append(out, body...), nil
}

// Decode читает id схемы писателя из заголовка и декодирует по ней.
// Возвращает тип события, id схемы и указатель на структуру события.
func Decode(data []byte) (eventType string, schemaID uint32, v any, err error) {
	if len(data) < 5 || data[0] != magicByte {
		return "", 0, nil, errors.New("events: bad wire format")
	}
	id := binary.BigEndian.Uint32(data[1:5])
	e, ok := byID[id]
	if !ok {
		return "", id, nil, ErrUnknownSchema
	}
	v = e.newValue()
	if err := avro.Unmarshal(e.schema, data[5:], v); err != nil {
		return "", id, nil, err
	}
	return e.eventType, id, v, nil
}
