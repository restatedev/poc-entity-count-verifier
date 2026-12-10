package mockdata

import (
	"os"

	"gopkg.in/yaml.v3"
)

type Entry struct {
	Count  int64   `yaml:"count"`
	Offset int64   `yaml:"offset"`
	Lag    float64 `yaml:"lag"`
}

// Data is tenant -> entity -> entry.
type Data map[string]map[string]Entry

func Load() (Data, error) {
	path := os.Getenv("MOCK_DATA")
	if path == "" {
		path = "internal/mockdata/counts.yaml"
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var d Data
	return d, yaml.Unmarshal(b, &d)
}
