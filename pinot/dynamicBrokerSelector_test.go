package pinot

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	zk "github.com/go-zookeeper/zk"
	"github.com/stretchr/testify/assert"
)

type fakeZkClient struct {
	getBytes []byte
	nextErr  error
	watch    <-chan zk.Event
}

func (f *fakeZkClient) GetW(_ string) ([]byte, *zk.Stat, <-chan zk.Event, error) {
	if err := f.nextErr; err != nil {
		f.nextErr = nil
		return nil, nil, nil, err
	}
	return f.getBytes, &zk.Stat{}, f.watch, nil
}

func TestExtractBrokers(t *testing.T) {
	brokers := extractBrokers(map[string]string{
		"BROKER_broker-1_1000": "ONLINE",
		"BROKER_broker-2_1000": "ONLINE",
	})
	assert.Equal(t, 2, len(brokers))
	assert.True(t, brokers[0] == "broker-1:1000" || brokers[0] == "broker-2:1000")
	assert.True(t, brokers[1] == "broker-1:1000" || brokers[1] == "broker-2:1000")
}

func TestExtractBrokerHostPort(t *testing.T) {
	host, port, err := extractBrokerHostPort("BROKER_broker-1_1000")
	assert.Equal(t, "broker-1", host)
	assert.Equal(t, "1000", port)
	assert.Nil(t, err)
	_, _, err = extractBrokerHostPort("broker-1:1000")
	assert.NotNil(t, err)
	_, _, err = extractBrokerHostPort("BROKER_broker-1_aaa")
	assert.NotNil(t, err)
}

func TestErrorInit(t *testing.T) {
	selector := &dynamicBrokerSelector{
		tableAwareBrokerSelector: tableAwareBrokerSelector{
			tableBrokerMap: map[string][]string{"myTable": {}},
		},
		zkConfig: &ZookeeperConfig{
			ZookeeperPath: []string{},
		},
	}
	err := selector.init()
	assert.NotNil(t, err)
}

func TestInitSuccess(t *testing.T) {
	originalConnect := zkConnect
	watch := make(chan zk.Event)
	defer func() {
		zkConnect = originalConnect
		close(watch)
	}()

	zkConnect = func(_ []string, _ time.Duration) (zkClient, <-chan zk.Event, error) {
		return &fakeZkClient{
			getBytes: []byte(`{"id":"brokerResource","mapFields":{"baseballStats_OFFLINE":{"Broker_127.0.0.1_8000":"ONLINE"}}}`),
			watch:    watch,
		}, watch, nil
	}

	selector := &dynamicBrokerSelector{
		zkConfig: &ZookeeperConfig{
			ZookeeperPath:     []string{"localhost:2123"},
			PathPrefix:        "/QuickStartCluster",
			SessionTimeoutSec: 1,
		},
	}
	err := selector.init()
	assert.NoError(t, err)
	assert.Equal(t, "127.0.0.1:8000", selector.allBrokerList[0])
	assert.Len(t, selector.tableBrokerMap["baseballStats"], 1)
}

func TestInitGetWError(t *testing.T) {
	originalConnect := zkConnect
	defer func() { zkConnect = originalConnect }()

	zkConnect = func(_ []string, _ time.Duration) (zkClient, <-chan zk.Event, error) {
		return &fakeZkClient{
			getBytes: []byte(`{"id":"brokerResource","mapFields":{}}`),
			nextErr:  fmt.Errorf("getw failed"),
		}, nil, nil
	}

	selector := &dynamicBrokerSelector{
		zkConfig: &ZookeeperConfig{
			ZookeeperPath:     []string{"localhost:2123"},
			PathPrefix:        "/QuickStartCluster",
			SessionTimeoutSec: 1,
		},
	}
	err := selector.init()
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "failed to set a watcher")
}

func TestInitRefreshExternalViewError(t *testing.T) {
	originalConnect := zkConnect
	defer func() { zkConnect = originalConnect }()

	zkConnect = func(_ []string, _ time.Duration) (zkClient, <-chan zk.Event, error) {
		return &fakeZkClient{
			getBytes: []byte("invalid"),
			watch:    make(chan zk.Event),
		}, make(chan zk.Event), nil
	}

	selector := &dynamicBrokerSelector{
		zkConfig: &ZookeeperConfig{
			ZookeeperPath:     []string{"localhost:2123"},
			PathPrefix:        "/QuickStartCluster",
			SessionTimeoutSec: 1,
		},
	}
	err := selector.init()
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "failed to unmarshal ExternalView")
}

func TestExternalViewUpdate(t *testing.T) {
	evBytes := []byte(`{"id":"brokerResource","simpleFields":{"BATCH_MESSAGE_MODE":"false","BUCKET_SIZE":"0","IDEAL_STATE_MODE":"CUSTOMIZED","NUM_PARTITIONS":"1","REBALANCE_MODE":"CUSTOMIZED","REPLICAS":"0","STATE_MODEL_DEF_REF":"BrokerResourceOnlineOfflineStateModel","STATE_MODEL_FACTORY_NAME":"DEFAULT"},"mapFields":{"baseballStats_OFFLINE":{"Broker_127.0.0.1_8000":"ONLINE", "Broker_127.0.0.1_9000":"ONLINE"}},"listFields":{}}`)
	ev, err := getExternalView(evBytes)
	assert.NotNil(t, ev)
	assert.Nil(t, err)
	assert.Equal(t, "brokerResource", ev.ID)
	assert.Equal(t, "false", ev.SimpleFields["BATCH_MESSAGE_MODE"])
	assert.Equal(t, 2, len(ev.MapFields["baseballStats_OFFLINE"]))
	assert.Equal(t, "ONLINE", ev.MapFields["baseballStats_OFFLINE"]["Broker_127.0.0.1_8000"])

	tableBrokerMap, allBrokerList := generateNewBrokerMappingExternalView(ev)
	assert.Equal(t, 1, len(tableBrokerMap))
	assert.Equal(t, 2, len(tableBrokerMap["baseballStats"]))
	for i := 0; i < 2; i++ {
		assert.True(t, tableBrokerMap["baseballStats"][i] == "127.0.0.1:8000" || tableBrokerMap["baseballStats"][i] == "127.0.0.1:9000")
	}
	assert.Equal(t, 2, len(allBrokerList))
	for i := 0; i < 2; i++ {
		assert.True(t, allBrokerList[i] == "127.0.0.1:8000" || allBrokerList[i] == "127.0.0.1:9000")
	}
}

func TestErrorExternalViewUpdate(t *testing.T) {
	ev, err := getExternalView([]byte(`random`))
	assert.Nil(t, ev)
	assert.NotNil(t, err)
}

func TestMockReadZNode(t *testing.T) {
	evBytes := []byte(`{"id":"brokerResource","simpleFields":{"BATCH_MESSAGE_MODE":"false","BUCKET_SIZE":"0","IDEAL_STATE_MODE":"CUSTOMIZED","NUM_PARTITIONS":"1","REBALANCE_MODE":"CUSTOMIZED","REPLICAS":"0","STATE_MODEL_DEF_REF":"BrokerResourceOnlineOfflineStateModel","STATE_MODEL_FACTORY_NAME":"DEFAULT"},"mapFields":{"baseballStats_OFFLINE":{"Broker_127.0.0.1_8000":"ONLINE", "Broker_127.0.0.1_9000":"ONLINE"}},"listFields":{}}`)
	client := &fakeZkClient{getBytes: evBytes}
	selector := &dynamicBrokerSelector{zkConn: client}
	_, err := selector.refreshExternalView()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(selector.tableBrokerMap))
	assert.Equal(t, 2, len(selector.tableBrokerMap["baseballStats"]))
	for i := 0; i < 2; i++ {
		assert.True(t, selector.tableBrokerMap["baseballStats"][i] == "127.0.0.1:8000" || selector.tableBrokerMap["baseballStats"][i] == "127.0.0.1:9000")
	}
	assert.Equal(t, 2, len(selector.allBrokerList))
	for i := 0; i < 2; i++ {
		assert.True(t, selector.allBrokerList[i] == "127.0.0.1:8000" || selector.allBrokerList[i] == "127.0.0.1:9000")
	}

	client.getBytes = []byte(`{"id":"brokerResource","simpleFields":{"BATCH_MESSAGE_MODE":"false","BUCKET_SIZE":"0","IDEAL_STATE_MODE":"CUSTOMIZED","NUM_PARTITIONS":"1","REBALANCE_MODE":"CUSTOMIZED","REPLICAS":"0","STATE_MODEL_DEF_REF":"BrokerResourceOnlineOfflineStateModel","STATE_MODEL_FACTORY_NAME":"DEFAULT"},"mapFields":{"baseballStats_OFFLINE":{"Broker_127.0.0.1_8000":"ONLINE"}},"listFields":{}}`)
	_, err = selector.refreshExternalView()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(selector.tableBrokerMap))
	assert.Equal(t, 1, len(selector.tableBrokerMap["baseballStats"]))
	assert.True(t, selector.tableBrokerMap["baseballStats"][0] == "127.0.0.1:8000")
	assert.Equal(t, 1, len(selector.allBrokerList))
	assert.True(t, selector.allBrokerList[0] == "127.0.0.1:8000")

	client.getBytes = []byte(`abc`)
	_, err = selector.refreshExternalView()
	assert.NotNil(t, err)
}

func TestRenewExternalViewWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		view := func(state string) []byte {
			return []byte(fmt.Sprintf(`{"mapFields":{"t_OFFLINE":{"Broker_host_8000":"%s"}}}`, state))
		}
		current := make(chan zk.Event, 1)
		client := &fakeZkClient{getBytes: view("ONLINE"), watch: current}
		selector := &dynamicBrokerSelector{zkConn: client}
		watch, err := selector.refreshExternalView()
		assert.NoError(t, err)
		go selector.setupWatcher(watch)

		fire := func(event zk.Event, data []byte) {
			next := make(chan zk.Event, 1)
			client.getBytes, client.watch = data, next
			current <- event
			close(current)
			current = next
			synctest.Wait()
		}
		changed := zk.Event{Type: zk.EventNodeDataChanged}
		fire(changed, view("OFFLINE"))
		_, err = selector.selectBroker("t")
		assert.Error(t, err)
		fire(changed, view("ONLINE"))
		broker, err := selector.selectBroker("t")
		assert.NoError(t, err)
		assert.Equal(t, "host:8000", broker)

		// A bad snapshot must keep both the previous mapping and the new watch.
		fire(zk.Event{Err: zk.ErrSessionExpired}, []byte("invalid"))
		broker, err = selector.selectBroker("t")
		assert.NoError(t, err)
		assert.Equal(t, "host:8000", broker)

		// Retry a deleted node until it is recreated.
		client.nextErr = zk.ErrNoNode
		fire(zk.Event{Type: zk.EventNodeDeleted}, view("OFFLINE"))
		time.Sleep(time.Second)
		synctest.Wait()
		_, err = selector.selectBroker("t")
		assert.Error(t, err)

		client.nextErr = zk.ErrClosing
		fire(changed, nil)
	})
}
