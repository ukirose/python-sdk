// The Go SDK in the same trial as lost_writes.py. Usage: trial flow OTHER_APP | trial other
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dapr/durabletask-go/workflow"
	"github.com/dapr/go-sdk/client"
)

func Flow(ctx *workflow.WorkflowContext) (any, error) {
	if err := ctx.CreateTimer(6 * time.Second).Await(nil); err != nil {
		return nil, err
	}
	var out string
	err := ctx.CallActivity("Quick", workflow.WithActivityAppID(os.Args[2])).Await(&out)
	return out, err
}

func Quick(ctx workflow.ActivityContext) (any, error) {
	fmt.Printf("START %s\n", ctx.GetTaskExecutionID())
	time.Sleep(100 * time.Millisecond)
	return "done", nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	r := workflow.NewRegistry()
	flow := os.Args[1] == "flow"
	var err error
	if flow {
		err = r.AddWorkflow(Flow)
	} else {
		err = r.AddActivity(Quick)
	}
	if err != nil {
		log.Fatal(err)
	}
	c, err := client.NewWorkflowClient()
	if err != nil {
		log.Fatal(err)
	}
	if err = c.StartWorker(ctx, r); err != nil {
		log.Fatal(err)
	}
	if !flow {
		<-ctx.Done()
		return
	}
	began := time.Now()
	id, err := c.ScheduleWorkflow(ctx, "Flow")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("SCHEDULED")
	wait, cancel := context.WithTimeout(ctx, 148*time.Second)
	defer cancel()
	state, err := c.WaitForWorkflowCompletion(wait, id)
	if err != nil {
		fmt.Printf("RESULT not finished after %.0f s: %v\n", time.Since(began).Seconds(), err)
		return
	}
	fmt.Printf("RESULT %s after %.0f s\n", state.RuntimeStatus, time.Since(began).Seconds())
}
