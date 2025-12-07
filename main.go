package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/influxdata/influxdb/logger"
	"github.com/influxdata/influxdb/tsdb"
	"github.com/influxdata/influxdb/toml"
	
	_ "github.com/influxdata/influxdb/tsdb/index/inmem"
	_ "github.com/influxdata/influxdb/tsdb/engine/tsm1"
)

var (
	dataPath = flag.String("data-dir", "/var/lib/influxdb/data", "InfluxDB data dir")
    walPath  = flag.String("wal-dir", "/var/lib/influxdb/wal", "InfluxDB WAL dir")
    coldDur  = flag.Duration("cold-dur", 20*time.Second, "Cold duration for compaction/snapshoting")
	timeout  = flag.Duration("timeout", 3*time.Minute, "Timeout to wait for all shards to become idle")
	sleep    = flag.Duration("poll-interval", 5*time.Second, "Polling interval")
	verbose  = flag.Bool("v", false, "Verbose logs")
)

func vprint(format string, a ...interface{}) {
	if *verbose {
		log.Printf(format, a...)
	}
}

func main() {
	flag.Parse()

	opt := tsdb.NewEngineOptions()
	opt.Config = tsdb.NewConfig()
	
	opt.MonitorDisabled = true
	opt.CompactionDisabled = false

	opt.EngineVersion = opt.Config.Engine
	opt.IndexVersion = opt.Config.Index
	
	opt.Config.WALDir = *walPath
	opt.Config.CacheSnapshotWriteColdDuration = toml.Duration(*coldDur)
	opt.Config.CompactFullWriteColdDuration = toml.Duration(*coldDur)

	ilog := logger.New(os.Stdout)
	
	store := tsdb.NewStore(*dataPath)
	store.EngineOptions = opt
	store.WithLogger(ilog)

    // Opening store with CompactionDisabled=false launches snapshot and full compaction
	if err := store.Open(); err != nil {
		log.Fatalf("store.Open() failed: %v", err)
	}

	defer func() {
		if err := store.Close(); err != nil {
			log.Printf("store.Close() warning: %v", err)
		}
	}()

	// retrieve shard ids
	shardIDs := store.ShardIDs()
	if len(shardIDs) == 0 {
		fmt.Println("No shard found, nothing to do.")
		return
	}
	fmt.Printf("Found %d shards. Waiting up to %v for them to become idle...\n", len(shardIDs), *timeout)

	deadline := time.Now().Add(*timeout)
	for {
		allIdle := true

		for _, id := range shardIDs {
			sh := store.Shard(id)
			if sh == nil {
				// shard can disappear between calls; skip
				continue
			}

            if isIdle, _ := sh.IsIdle(); isIdle {
			    if err := sh.Free(); err != nil {
			        allIdle = false
				    continue
			    }
		    }else{
		        allIdle = false
		    }
		}

		if allIdle {
			fmt.Println("Every shards are idle, cleaning is done.")
			break
		}

		if time.Now().After(deadline) {
			fmt.Printf("Timeout %v , cleaning aborted.\n", *timeout)
			break
		}

		time.Sleep(*sleep)
	}

	fmt.Println("Done.")
}
