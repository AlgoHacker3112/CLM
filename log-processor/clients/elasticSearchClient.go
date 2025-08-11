package clients

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
	"time"
	"log-processor/message"
    "github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
)


type ElasticsearchService struct {
	client *elasticsearch.Client
}

func NewElasticsearchService() (*ElasticsearchService, error) {
	cfg := elasticsearch.Config{
		Addresses: []string{
			"http://localhost:9200",
		},
	}
	
	client, err := elasticsearch.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("error creating elasticsearch client: %v", err)
	}
	
	return &ElasticsearchService{client: client}, nil
}

func (es *ElasticsearchService) IndexLogEntry(logEntry message.LogEntry) error {
	data, err := json.Marshal(logEntry)
	if err != nil {
		return err
	}

	// Use date-based index naming for better organization
	indexName := fmt.Sprintf("logs-%s", time.Now().Format("2006.01.02"))

	req := esapi.IndexRequest{
		Index:   indexName,
		Body:    bytes.NewReader(data),
		Refresh: "true",
	}

	res, err := req.Do(context.Background(), es.client)

	
	if err != nil {
		fmt.Printf("error occured %v", err)
		return err
	}
	defer res.Body.Close()
	fmt.Printf("Status Code: %d\n", res.StatusCode)
	fmt.Printf("Status: %s\n", res.Status())
	fmt.Printf("Is Error: %t\n", res.IsError())
	fmt.Printf("Full Response: %s\n", res.String())

	if res.IsError() {
		return fmt.Errorf("error indexing log: %s", res.Status())
	}
	fmt.Println("Message recieved in elastic search")
	return nil
}

