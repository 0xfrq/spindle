package workers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/spindle-workflow/spindle/pkg/sdk"
)

// NewRegistry builds a handler registry. When demo is true the built-in
// demonstration handlers are registered so examples and end-to-end tests can
// run without custom code. Production deployments register their own handlers
// and disable demo handlers with SPINDLE_DEMO_HANDLERS=false.
func NewRegistry(demo bool) *sdk.Registry {
	reg := sdk.NewRegistry()
	if demo {
		RegisterDemoHandlers(reg)
	}
	return reg
}

// DemoTaskTypes lists every task type registered by RegisterDemoHandlers.
func DemoTaskTypes() []string {
	reg := sdk.NewRegistry()
	RegisterDemoHandlers(reg)
	return reg.TaskTypes()
}

// RegisterDemoHandlers binds the built-in demonstration task types.
func RegisterDemoHandlers(reg *sdk.Registry) {
	reg.MustRegister("core.echo", sdk.HandlerFunc(handleEcho))
	reg.MustRegister("core.delay", sdk.HandlerFunc(handleDelay))
	reg.MustRegister("core.fail", sdk.HandlerFunc(handleFail))
	reg.MustRegister("core.flaky", sdk.HandlerFunc(handleFlaky))
	reg.MustRegister("core.side_effect", sdk.HandlerFunc(handleSideEffect))
	reg.MustRegister("payment.validate", sdk.HandlerFunc(handlePaymentValidate))
	reg.MustRegister("inventory.reserve", sdk.HandlerFunc(handleInventoryReserve))
	reg.MustRegister("invoice.generate", sdk.HandlerFunc(handleInvoiceGenerate))
	reg.MustRegister("notification.send", sdk.HandlerFunc(handleNotificationSend))
}

func decodeInput(input []byte, dst any) error {
	if len(input) == 0 {
		input = []byte("{}")
	}
	if err := json.Unmarshal(input, dst); err != nil {
		return sdk.Permanent("INVALID_INPUT", "task input is not valid for this handler: "+err.Error())
	}
	return nil
}

func stableID(prefix, key string, n int) string {
	sum := sha256.Sum256([]byte(key))
	return prefix + "_" + hex.EncodeToString(sum[:n/2])
}

func jsonBytes(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte("null")
	}
	return b
}

// core.echo returns its input unchanged. It is the simplest smoke-test task.
func handleEcho(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
	tc.Log("INFO", "echoing input", "bytes", len(input))
	if len(input) == 0 {
		return []byte("{}"), nil
	}
	return input, nil
}

type delayInput struct {
	DurationMS int `json:"duration_ms"`
	SleepMS    int `json:"sleep_ms"`
}

// core.delay sleeps for duration_ms (or sleep_ms) while reporting progress and
// honouring cancellation/deadline through the task context.
func handleDelay(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
	var in delayInput
	if err := decodeInput(input, &in); err != nil {
		return nil, err
	}
	ms := in.DurationMS
	if ms == 0 {
		ms = in.SleepMS
	}
	if ms < 0 {
		ms = 0
	}
	if ms > 60*60*1000 {
		return nil, sdk.Permanent("INVALID_INPUT", "duration_ms must be at most 3600000")
	}
	if ms == 0 {
		return jsonBytes(map[string]any{"slept_ms": 0}), nil
	}
	tc.Log("INFO", "sleeping", "duration_ms", ms)
	start := time.Now()
	timer := time.NewTimer(time.Duration(ms) * time.Millisecond)
	defer timer.Stop()
	progress := time.NewTicker(time.Duration(max(ms/4, 50)) * time.Millisecond)
	defer progress.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			elapsed := time.Since(start).Milliseconds()
			tc.Log("INFO", "delay finished", "elapsed_ms", elapsed)
			return jsonBytes(map[string]any{"slept_ms": elapsed}), nil
		case <-progress.C:
			_ = tc.Progress(ctx, "sleeping", map[string]any{"elapsed_ms": time.Since(start).Milliseconds(), "duration_ms": ms})
		}
	}
}

type failInput struct {
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
	Code      string `json:"code"`
}

// core.fail always fails; used by examples and failure-injection tests.
func handleFail(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
	var in failInput
	if err := decodeInput(input, &in); err != nil {
		return nil, err
	}
	msg := in.Message
	if msg == "" {
		msg = fmt.Sprintf("intentional failure from %s", tc.TaskKey)
	}
	code := in.Code
	if code == "" {
		code = "INTENTIONAL_FAILURE"
	}
	tc.Log("ERROR", "failing as requested", "code", code, "retryable", in.Retryable)
	if in.Retryable {
		return nil, sdk.Retryable(code, msg)
	}
	return nil, sdk.Permanent(code, msg)
}

type flakyInput struct {
	FailTimes int    `json:"fail_times"`
	Message   string `json:"message"`
	Code      string `json:"code"`
}

// core.flaky fails on its first fail_times attempts and then succeeds. The
// attempt number comes from the authoritative attempt record, so the behaviour
// is deterministic across workers and redeliveries.
func handleFlaky(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
	var in flakyInput
	if err := decodeInput(input, &in); err != nil {
		return nil, err
	}
	if tc.AttemptNumber <= in.FailTimes {
		msg := in.Message
		if msg == "" {
			msg = fmt.Sprintf("simulated transient failure on attempt %d of %d", tc.AttemptNumber, in.FailTimes)
		}
		code := in.Code
		if code == "" {
			code = "TRANSIENT_FAILURE"
		}
		tc.Log("WARN", "flaky attempt failing", "attempt", tc.AttemptNumber, "fail_times", in.FailTimes)
		return nil, sdk.Retryable(code, msg)
	}
	tc.Log("INFO", "flaky task succeeded", "attempt", tc.AttemptNumber)
	return jsonBytes(map[string]any{"ok": true, "attempt": tc.AttemptNumber, "idempotency_key": tc.IdempotencyKey}), nil
}

type sideEffectInput struct {
	Target string `json:"target"`
	WorkMS int    `json:"work_ms"`
}

// core.side_effect models an external side effect (sending an email, charging
// a card) made idempotent through tc.IdempotencyKey. Spindle guarantees
// at-least-once delivery, so the effect identity is derived deterministically
// from the logical task key: re-executions observe the same effect ID instead
// of applying a duplicate effect.
func handleSideEffect(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
	var in sideEffectInput
	if err := decodeInput(input, &in); err != nil {
		return nil, err
	}
	effectID := stableID("eff", tc.IdempotencyKey+"|"+in.Target, 16)
	tc.Log("INFO", "applying side effect idempotently", "effect_id", effectID, "idempotency_key", tc.IdempotencyKey, "target", in.Target, "attempt", tc.AttemptNumber)
	if in.WorkMS > 0 {
		timer := time.NewTimer(time.Duration(in.WorkMS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	} else {
		// Yield so cancellation and lease heartbeats can be observed.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	return jsonBytes(map[string]any{
		"effect_id": effectID, "idempotency_key": tc.IdempotencyKey, "target": in.Target,
		"attempt": tc.AttemptNumber, "applied": true,
	}), nil
}

type paymentInput struct {
	OrderID      string  `json:"order_id"`
	Amount       float64 `json:"amount"`
	Currency     string  `json:"currency"`
	CardDeclined bool    `json:"card_declined"`
	Customer     string  `json:"customer_email"`
}

func handlePaymentValidate(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
	var in paymentInput
	if err := decodeInput(input, &in); err != nil {
		return nil, err
	}
	if in.OrderID == "" {
		return nil, sdk.Permanent("INVALID_ORDER", "order_id is required")
	}
	if in.Amount <= 0 {
		return nil, sdk.Permanent("INVALID_AMOUNT", "amount must be greater than zero")
	}
	if in.CardDeclined {
		tc.Log("WARN", "payment declined", "order_id", in.OrderID)
		return nil, sdk.Permanent("PAYMENT_DECLINED", "the payment provider declined the card")
	}
	currency := in.Currency
	if currency == "" {
		currency = "USD"
	}
	paymentID := stableID("pay", tc.IdempotencyKey+"|"+in.OrderID, 16)
	tc.Log("INFO", "payment authorized", "payment_id", paymentID, "order_id", in.OrderID, "amount", in.Amount, "currency", currency)
	return jsonBytes(map[string]any{
		"payment_id": paymentID, "order_id": in.OrderID, "status": "authorized",
		"amount": in.Amount, "currency": currency, "authorized_at": time.Now().UTC().Format(time.RFC3339),
	}), nil
}

type inventoryItem struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

type inventoryInput struct {
	OrderID    string          `json:"order_id"`
	Items      []inventoryItem `json:"items"`
	OutOfStock bool            `json:"out_of_stock"`
	Transient  bool            `json:"transient_failure"`
}

func handleInventoryReserve(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
	var in inventoryInput
	if err := decodeInput(input, &in); err != nil {
		return nil, err
	}
	if in.OrderID == "" {
		return nil, sdk.Permanent("INVALID_ORDER", "order_id is required")
	}
	if len(in.Items) == 0 {
		return nil, sdk.Permanent("INVALID_ITEMS", "at least one item is required")
	}
	if in.Transient {
		return nil, sdk.Retryable("WAREHOUSE_UNAVAILABLE", "warehouse service is temporarily unavailable")
	}
	if in.OutOfStock {
		return nil, sdk.Permanent("OUT_OF_STOCK", "one or more items are out of stock")
	}
	for i, it := range in.Items {
		if it.SKU == "" || it.Quantity <= 0 {
			return nil, sdk.Permanent("INVALID_ITEMS", fmt.Sprintf("items[%d] needs a sku and a positive quantity", i))
		}
	}
	reservationID := stableID("res", tc.IdempotencyKey+"|"+in.OrderID, 16)
	tc.Log("INFO", "inventory reserved", "reservation_id", reservationID, "items", len(in.Items))
	return jsonBytes(map[string]any{
		"reservation_id": reservationID, "order_id": in.OrderID, "status": "reserved", "items": in.Items,
	}), nil
}

type invoiceInput struct {
	OrderID  string  `json:"order_id"`
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
	TaxRate  float64 `json:"tax_rate"`
}

func handleInvoiceGenerate(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
	var in invoiceInput
	if err := decodeInput(input, &in); err != nil {
		return nil, err
	}
	if in.OrderID == "" {
		return nil, sdk.Permanent("INVALID_ORDER", "order_id is required")
	}
	if in.Amount <= 0 {
		return nil, sdk.Permanent("INVALID_AMOUNT", "amount must be greater than zero")
	}
	if in.TaxRate < 0 || in.TaxRate > 1 {
		return nil, sdk.Permanent("INVALID_TAX_RATE", "tax_rate must be between 0 and 1")
	}
	currency := in.Currency
	if currency == "" {
		currency = "USD"
	}
	tax := in.Amount * in.TaxRate
	total := in.Amount + tax
	invoiceID := stableID("inv", tc.IdempotencyKey+"|"+in.OrderID, 16)
	number := "INV-" + time.Now().UTC().Format("20060102") + "-" + invoiceID[len(invoiceID)-6:]
	tc.Log("INFO", "invoice generated", "invoice_id", invoiceID, "number", number, "total", total)
	return jsonBytes(map[string]any{
		"invoice_id": invoiceID, "invoice_number": number, "order_id": in.OrderID,
		"subtotal": in.Amount, "tax": tax, "total": total, "currency": currency,
	}), nil
}

type notificationInput struct {
	Channel  string         `json:"channel"`
	To       string         `json:"to"`
	Template string         `json:"template"`
	Data     map[string]any `json:"data"`
	Fail     bool           `json:"fail"`
}

func handleNotificationSend(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
	var in notificationInput
	if err := decodeInput(input, &in); err != nil {
		return nil, err
	}
	channel := in.Channel
	if channel == "" {
		channel = "email"
	}
	if in.To == "" {
		return nil, sdk.Permanent("INVALID_RECIPIENT", "to is required")
	}
	if in.Fail {
		return nil, sdk.Retryable("NOTIFICATION_PROVIDER_UNAVAILABLE", "notification provider is temporarily unavailable")
	}
	notificationID := stableID("ntf", tc.IdempotencyKey+"|"+channel+"|"+in.To, 16)
	tc.Log("INFO", "notification sent", "notification_id", notificationID, "channel", channel, "template", in.Template)
	return jsonBytes(map[string]any{
		"notification_id": notificationID, "channel": channel, "to": in.To,
		"template": in.Template, "delivered": true,
	}), nil
}
