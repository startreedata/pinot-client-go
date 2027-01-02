package pinot

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	zk "github.com/go-zookeeper/zk"

	log "github.com/sirupsen/logrus"
)

const (
	brokerExternalViewPath = "EXTERNALVIEW/brokerResource"
)

// ReadZNode reads a ZNode content as bytes from Zookeeper
type ReadZNode func(path string) ([]byte, error)

type zkClient interface {
	GetW(path string) ([]byte, *zk.Stat, <-chan zk.Event, error)
}

var zkConnect = func(servers []string, timeout time.Duration) (zkClient, <-chan zk.Event, error) {
	return zk.Connect(servers, timeout)
}

type dynamicBrokerSelector struct {
	zkConfig           *ZookeeperConfig
	zkConn             zkClient
	externalViewZkPath string
	tableAwareBrokerSelector
}

type externalView struct {
	SimpleFields map[string]string              `json:"simpleFields"`
	MapFields    map[string](map[string]string) `json:"mapFields"`
	ListFields   map[string]([]string)          `json:"listFields"`
	ID           string                         `json:"id"`
}

func (s *dynamicBrokerSelector) init() error {
	var err error
	s.zkConn, _, err = zkConnect(s.zkConfig.ZookeeperPath, time.Duration(s.zkConfig.SessionTimeoutSec)*time.Second)
	if err != nil {
		return fmt.Errorf("failed to connect to zookeeper: %v, error: %v", s.zkConfig.ZookeeperPath, err)
	}
	s.externalViewZkPath = s.zkConfig.PathPrefix + "/" + brokerExternalViewPath
	watch, err := s.refreshExternalView()
	if err != nil {
		return err
	}
	go s.setupWatcher(watch)
	return nil
}

func (s *dynamicBrokerSelector) setupWatcher(watch <-chan zk.Event) {
	for {
		ev, ok := <-watch
		if !ok || ev.Err == zk.ErrClosing {
			return
		}
		if ev.Err != nil {
			log.Error("GetW watcher error", ev.Err)
		}

		// Each event consumes the watch, including deletion and session errors.
		for {
			var err error
			watch, err = s.refreshExternalView()
			if err == nil {
				break
			}
			if errors.Is(err, zk.ErrClosing) {
				return
			}
			log.Errorf("Failed to refresh ExternalView: %v", err)
			if watch != nil {
				// Invalid data, but the next change is already being watched.
				break
			}
			time.Sleep(time.Second)
		}
	}
}

// GetW returns the snapshot and its one-shot watch together, so a change
// during decoding cannot fall between reading the data and setting the watch.
func (s *dynamicBrokerSelector) refreshExternalView() (<-chan zk.Event, error) {
	node, _, watch, err := s.zkConn.GetW(s.externalViewZkPath)
	if err != nil {
		return nil, fmt.Errorf("failed to set a watcher on ExternalView path: %s, error: %w", s.externalViewZkPath, err)
	}
	ev, err := getExternalView(node)
	if err != nil {
		return watch, err
	}
	newTableBrokerMap, newAllBrokerList := generateNewBrokerMappingExternalView(ev)
	s.rwMux.Lock()
	s.tableBrokerMap = newTableBrokerMap
	s.allBrokerList = newAllBrokerList
	s.rwMux.Unlock()
	return watch, nil
}

func getExternalView(evBytes []byte) (*externalView, error) {
	var ev externalView
	if err := json.Unmarshal(evBytes, &ev); err != nil {
		return nil, fmt.Errorf("failed to unmarshal ExternalView: %s, Error: %v", evBytes, err)
	}
	return &ev, nil
}

func generateNewBrokerMappingExternalView(ev *externalView) (map[string]([]string), []string) {
	tableBrokerMap := map[string]([]string){}
	allBrokerList := []string{}
	for table, brokerMapping := range ev.MapFields {
		tableName := extractTableName(table)
		tableBrokerMap[tableName] = extractBrokers(brokerMapping)
		allBrokerList = append(allBrokerList, tableBrokerMap[tableName]...)
	}
	return tableBrokerMap, allBrokerList
}

func extractBrokers(brokerMap map[string]string) []string {
	brokerList := []string{}
	for brokerName, status := range brokerMap {
		if status == "ONLINE" {
			host, port, err := extractBrokerHostPort(brokerName)
			if err == nil {
				brokerList = append(brokerList, strings.Join([]string{host, port}, ":"))
			}
		}
	}
	return brokerList
}

func extractBrokerHostPort(brokerKey string) (string, string, error) {
	splits := strings.Split(brokerKey, "_")
	if len(splits) < 2 {
		return "", "", fmt.Errorf("invalid Broker Key: %s, should be in the format of Broker_[hostname]_[port]", brokerKey)
	}
	_, err := strconv.Atoi(splits[len(splits)-1])
	if err != nil {
		return "", "", fmt.Errorf("failed to parse broker port:%s to integer, Error: %v", splits[len(splits)-1], err)
	}
	return splits[len(splits)-2], splits[len(splits)-1], nil
}
