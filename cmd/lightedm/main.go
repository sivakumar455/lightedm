package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sivakumar455/lightedm/internal/api"
	"github.com/sivakumar455/lightedm/internal/broker"
	"github.com/sivakumar455/lightedm/internal/mcp"
	"github.com/sivakumar455/lightedm/internal/store"
	"github.com/sivakumar455/lightedm/pkg/client"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "lightedm: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	// Default to "serve" when invoked with no arguments or flags only.
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return runServe(args)
	}

	switch args[0] {
	case "serve":
		return runServe(args[1:])
	case "topic":
		return runTopic(args[1:])
	case "produce":
		return runProduce(args[1:])
	case "tail":
		return runTail(args[1:])
	case "group":
		return runGroup(args[1:])
	case "replay":
		return runReplay(args[1:])
	case "mcp":
		return runMCP(args[1:])
	case "help", "-h", "--help":
		printUsage()
		return nil
	default:
		printUsage()
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func printUsage() {
	fmt.Print(`lightedm - lightweight, agent-native event broker

Usage:
  lightedm [serve] [-addr :8080] [-db lightedm.db]
  lightedm topic <create|list|get|delete> [flags]
  lightedm produce -topic <name> -payload '<json>' [flags]
  lightedm tail -group <name> [-topics a,b] [-ack] [flags]
  lightedm group <list|subscribe|lag|reset> [flags]
  lightedm replay -topic <name> [-group <name>] [-list] [flags]
  lightedm mcp [-db lightedm.db | -url http://localhost:8080]
`)
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	addr := fs.String("addr", ":8080", "HTTP listen address")
	dbPath := fs.String("db", "lightedm.db", "SQLite database path")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if *dbPath != ":memory:" {
		lock, ok := store.TryAcquireServerLock(*dbPath)
		if !ok {
			return fmt.Errorf("another lightedm serve instance holds %s.lock (use 'lightedm mcp -url ...' to share the running server)", *dbPath)
		}
		defer lock.Release()
	}

	st, err := store.OpenSQLite(*dbPath)
	if err != nil {
		return fmt.Errorf("open sqlite store: %w", err)
	}
	defer func() { _ = st.Close() }()

	brk := broker.New(st)
	defer func() { _ = brk.Close() }()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.NewServer(brk),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("lightedm listening on %s (sqlite WAL: %s)", *addr, *dbPath)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
		log.Println("shutting down...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
}

func runTopic(args []string) error {
	if len(args) == 0 {
		return errors.New("topic subcommand required: create, list, get, delete")
	}
	sub := args[0]
	fs := flag.NewFlagSet("topic "+sub, flag.ContinueOnError)
	baseURL := fs.String("url", "http://localhost:8080", "lightedm server URL")
	name := fs.String("name", "", "topic name")
	partitions := fs.Int("partitions", 1, "number of partitions (create)")
	mode := fs.String("mode", string(client.TopicModeLog), "topic mode: log or compact (create)")
	maxRetries := fs.Int("max-retries", 3, "max retries before DLQ (create)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	c := client.New(*baseURL)
	ctx := context.Background()

	switch sub {
	case "create":
		if *name == "" {
			return errors.New("-name is required")
		}
		t, err := c.CreateTopic(ctx, client.CreateTopicRequest{
			Name:       *name,
			Partitions: *partitions,
			Mode:       client.TopicMode(*mode),
			MaxRetries: *maxRetries,
		})
		if err != nil {
			return err
		}
		return printJSON(t)
	case "list":
		topics, err := c.ListTopics(ctx)
		if err != nil {
			return err
		}
		return printJSON(topics)
	case "get":
		if *name == "" {
			return errors.New("-name is required")
		}
		t, err := c.GetTopic(ctx, *name)
		if err != nil {
			return err
		}
		return printJSON(t)
	case "delete":
		if *name == "" {
			return errors.New("-name is required")
		}
		if err := c.DeleteTopic(ctx, *name); err != nil {
			return err
		}
		fmt.Printf("deleted topic %s\n", *name)
		return nil
	default:
		return fmt.Errorf("unknown topic subcommand %q (want create|list|get|delete)", sub)
	}
}

func runProduce(args []string) error {
	fs := flag.NewFlagSet("produce", flag.ContinueOnError)
	baseURL := fs.String("url", "http://localhost:8080", "lightedm server URL")
	topic := fs.String("topic", "", "topic name")
	id := fs.String("id", "", "optional event ID for idempotency")
	key := fs.String("key", "", "partition/compaction key")
	evType := fs.String("type", "", "event type")
	agentID := fs.String("agent", "", "agent ID")
	sessionID := fs.String("session", "", "session ID")
	traceID := fs.String("trace", "", "trace ID")
	payload := fs.String("payload", "", "JSON payload")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topic == "" || *payload == "" {
		return errors.New("-topic and -payload are required")
	}
	if !json.Valid([]byte(*payload)) {
		return errors.New("-payload must be valid JSON")
	}

	c := client.New(*baseURL)
	res, err := c.Produce(context.Background(), *topic, client.ProduceEvent{
		ID:        *id,
		Key:       *key,
		Type:      *evType,
		AgentID:   *agentID,
		SessionID: *sessionID,
		TraceID:   *traceID,
		Payload:   json.RawMessage(*payload),
	})
	if err != nil {
		return err
	}
	return printJSON(res)
}

func runTail(args []string) error {
	fs := flag.NewFlagSet("tail", flag.ContinueOnError)
	baseURL := fs.String("url", "http://localhost:8080", "lightedm server URL")
	group := fs.String("group", "", "consumer group name")
	topicsCSV := fs.String("topics", "", "comma-separated topics to subscribe before tailing")
	limit := fs.Int("limit", 50, "max events per batch")
	visibility := fs.Duration("visibility", 30*time.Second, "visibility timeout")
	autoAck := fs.Bool("ack", false, "automatically acknowledge delivered events")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *group == "" {
		return errors.New("-group is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c := client.New(*baseURL)
	if *topicsCSV != "" {
		var topics []string
		for _, t := range strings.Split(*topicsCSV, ",") {
			if t = strings.TrimSpace(t); t != "" {
				topics = append(topics, t)
			}
		}
		if len(topics) > 0 {
			if _, err := c.Subscribe(ctx, *group, topics); err != nil {
				return err
			}
		}
	}

	err := c.Stream(ctx, *group, client.StreamOptions{
		Limit:      *limit,
		Visibility: *visibility,
	}, func(ev client.Event) error {
		b, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		fmt.Println(string(b))
		if *autoAck {
			return c.Ack(ctx, *group, []client.AckItem{{
				Topic:     ev.Topic,
				Partition: ev.Partition,
				Offset:    ev.Offset,
			}})
		}
		return nil
	})
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func runGroup(args []string) error {
	if len(args) == 0 {
		return errors.New("group subcommand required: list, subscribe, lag, reset")
	}
	sub := args[0]
	fs := flag.NewFlagSet("group "+sub, flag.ContinueOnError)
	baseURL := fs.String("url", "http://localhost:8080", "lightedm server URL")
	group := fs.String("group", "", "consumer group name")
	topicsCSV := fs.String("topics", "", "comma-separated topic names (subscribe)")
	topic := fs.String("topic", "", "topic name (reset)")
	position := fs.String("position", "earliest", "reset position: earliest or latest")
	offset := fs.Int64("offset", -1, "explicit reset offset (overrides -position)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	c := client.New(*baseURL)
	ctx := context.Background()

	switch sub {
	case "list":
		groups, err := c.ListGroups(ctx)
		if err != nil {
			return err
		}
		return printJSON(groups)
	case "subscribe":
		if *group == "" || *topicsCSV == "" {
			return errors.New("-group and -topics are required")
		}
		var topics []string
		for _, t := range strings.Split(*topicsCSV, ",") {
			if t = strings.TrimSpace(t); t != "" {
				topics = append(topics, t)
			}
		}
		s, err := c.Subscribe(ctx, *group, topics)
		if err != nil {
			return err
		}
		return printJSON(s)
	case "lag":
		if *group == "" {
			return errors.New("-group is required")
		}
		offsets, err := c.GetGroupLag(ctx, *group)
		if err != nil {
			return err
		}
		return printJSON(offsets)
	case "reset":
		if *group == "" || *topic == "" {
			return errors.New("-group and -topic are required")
		}
		req := client.ResetOffsetRequest{
			Topic:    *topic,
			Position: *position,
		}
		if *offset >= 0 {
			req.Offset = offset
			req.Position = ""
		}
		if err := c.ResetGroupOffset(ctx, *group, req); err != nil {
			return err
		}
		fmt.Printf("reset group %s on topic %s\n", *group, *topic)
		return nil
	default:
		return fmt.Errorf("unknown group subcommand %q (want list|subscribe|lag|reset)", sub)
	}
}

func runReplay(args []string) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	baseURL := fs.String("url", "http://localhost:8080", "lightedm server URL")
	topic := fs.String("topic", "", "topic name")
	group := fs.String("group", "", "optional consumer group filter")
	limit := fs.Int("limit", 100, "max entries to list")
	listOnly := fs.Bool("list", false, "list DLQ entries without replaying")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topic == "" {
		return errors.New("-topic is required")
	}

	c := client.New(*baseURL)
	ctx := context.Background()

	if *listOnly {
		entries, err := c.ListDLQ(ctx, *topic, *group, *limit)
		if err != nil {
			return err
		}
		return printJSON(entries)
	}

	results, err := c.ReplayDLQ(ctx, *topic, client.DLQReplayRequest{Group: *group})
	if err != nil {
		return err
	}
	return printJSON(results)
}

func runMCP(args []string) error {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	dbPath := fs.String("db", "", "SQLite database path for embedded MCP mode")
	baseURL := fs.String("url", "", "remote lightedm server URL (e.g. http://localhost:8080)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var c *client.Client
	var err error
	switch {
	case *baseURL != "":
		c = client.New(*baseURL)
	default:
		path := *dbPath
		if path == "" {
			path = "lightedm.db"
		}
		c, err = client.NewEmbedded(path)
		if err != nil {
			return fmt.Errorf("open embedded client: %w", err)
		}
	}
	defer func() { _ = c.Close() }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := mcp.NewServer(c)
	return srv.Serve(ctx, os.Stdin, os.Stdout)
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
