package worker

import (
	"context"
	"encoding/json"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"

	"live-code-execution-area/internal/broker"
	"live-code-execution-area/internal/models"
	"live-code-execution-area/internal/sandbox"
)

type Worker struct {
	id      int
	sandbox *sandbox.Sandbox
	conn    *amqp.Connection
}

func New(id int, sb *sandbox.Sandbox, conn *amqp.Connection) *Worker {
	return &Worker{
		id:      id,
		sandbox: sb,
		conn:    conn,
	}
}

func (w *Worker) Run(ctx context.Context) error {
	consumeCh, err := w.conn.Channel()
	if err != nil {
		return err
	}
	defer consumeCh.Close()

	if err := broker.DeclareQueues(consumeCh); err != nil {
		return err
	}

	publishCh, err := w.conn.Channel()
	if err != nil {
		return err
	}
	defer publishCh.Close()

	msgs, err := broker.Consume(consumeCh, broker.QueueSubmissions)
	if err != nil {
		return err
	}

	log.Printf("worker %d: waiting for jobs", w.id)

	for {
		select {
		case <-ctx.Done():
			log.Printf("worker %d: shutting down", w.id)
			return nil
		case msg, ok := <-msgs:
			if !ok {
				log.Printf("worker %d: channel closed", w.id)
				return nil
			}
			w.processJob(ctx, publishCh, msg)
		}
	}
}

func (w *Worker) processJob(ctx context.Context, publishCh *amqp.Channel, msg amqp.Delivery) {
	var sub models.SubmissionMessage
	if err := json.Unmarshal(msg.Body, &sub); err != nil {
		log.Printf("worker %d: failed to unmarshal message: %v", w.id, err)
		msg.Nack(false, false)
		return
	}

	log.Printf("worker %d: processing submission %s", w.id, sub.ID)

	runningResult := models.ResultMessage{
		ID:     sub.ID,
		Status: models.StatusRunning,
	}
	w.publishResult(publishCh, &runningResult)

	execResult, err := w.sandbox.Execute(ctx, sub.Code)

	var finalResult models.ResultMessage
	finalResult.ID = sub.ID

	if err != nil {
		log.Printf("worker %d: execution error for %s: %v", w.id, sub.ID, err)
		finalResult.Status = models.StatusFailed
		finalResult.Stderr = err.Error()
	} else if execResult.TimedOut {
		finalResult.Status = models.StatusTimeout
		finalResult.Stdout = execResult.Stdout
		finalResult.Stderr = execResult.Stderr
		finalResult.ExecTimeMs = execResult.ExecTimeMs
	} else if execResult.ExitCode != 0 {
		finalResult.Status = models.StatusFailed
		finalResult.Stdout = execResult.Stdout
		finalResult.Stderr = execResult.Stderr
		finalResult.ExitCode = execResult.ExitCode
		finalResult.ExecTimeMs = execResult.ExecTimeMs
	} else {
		finalResult.Status = models.StatusCompleted
		finalResult.Stdout = execResult.Stdout
		finalResult.Stderr = execResult.Stderr
		finalResult.ExitCode = execResult.ExitCode
		finalResult.ExecTimeMs = execResult.ExecTimeMs
	}

	w.publishResult(publishCh, &finalResult)
	msg.Ack(false)
	log.Printf("worker %d: finished submission %s with status %s", w.id, sub.ID, finalResult.Status)
}

func (w *Worker) publishResult(ch *amqp.Channel, result *models.ResultMessage) {
	data, err := json.Marshal(result)
	if err != nil {
		log.Printf("worker %d: failed to marshal result: %v", w.id, err)
		return
	}
	if err := broker.Publish(ch, broker.QueueResults, data); err != nil {
		log.Printf("worker %d: failed to publish result: %v", w.id, err)
	}
}
