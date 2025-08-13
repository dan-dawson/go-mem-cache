package cache

import (
	"context"
	"fmt"
	"time"
)

type Cache struct {
	ReqChan chan CacheCommand
}

func New() Cache {
	return Cache{
		ReqChan: make(chan CacheCommand),
	}
}

var ttl = time.Minute * 15

type CacheData map[string]Item

type Item struct {
	Data       interface{}
	ExpireTime time.Time
}

type CacheCommand struct {
	RequestCommand Command
	Id             string
	Data           interface{}
	RespChan       chan Response
}

type Response struct {
	Data    interface{}
	Success bool
	Err     error
}

type Command int

const (
	ADD = iota
	UPDATE
	DELETE
	GET
)

func (c *Cache) StartCache(ctx context.Context) {
	cache := make(CacheData)
	for {
		select {
		case <-ctx.Done():
			fmt.Println("Received termination signal, shutting down cache...")
			return
		case req := <-c.ReqChan:
			switch req.RequestCommand {
			case ADD:
				fmt.Println("add data hit")
				_, exists := cache[req.Id]
				if !exists {
					cache[req.Id] = Item{
						Data:       req.Data,
						ExpireTime: time.Now().Add(ttl),
					}
					req.RespChan <- Response{
						Data:    nil,
						Success: true,
						Err:     nil,
					}
					continue
				}
				req.RespChan <- Response{
					Data:    nil,
					Success: false,
					Err:     fmt.Errorf("item already exists with key %s", req.Id),
				}
			case GET:
				fmt.Println("get data hit")
				_, exists := cache[req.Id]
				if exists {
					req.RespChan <- Response{
						Data:    cache[req.Id],
						Success: true,
						Err:     nil,
					}
					continue
				}
				req.RespChan <- Response{
					Data:    nil,
					Success: false,
					Err:     fmt.Errorf("item does not exist with key %s", req.Id),
				}
			case UPDATE:
				err := cache.UpdateData(req)
				if err != nil {
					req.RespChan <- Response{
						Data:    nil,
						Success: false,
						Err:     err,
					}
					continue
				}
				req.RespChan <- Response{
					Data:    nil,
					Success: true,
					Err:     err,
				}
			case DELETE:
				err := cache.DeleteData(req)
				if err != nil {
					req.RespChan <- Response{
						Data:    nil,
						Success: false,
						Err:     err,
					}
					continue
				}
				req.RespChan <- Response{
					Data:    nil,
					Success: true,
					Err:     err,
				}
			default:
				req.RespChan <- Response{
					Data:    nil,
					Success: false,
					Err:     fmt.Errorf("unexpected command for cache"),
				}
			}
		default:
			continue
		}
	}
}

func (c *CacheData) AddData(comm CacheCommand) error {
	_, exists := (*c)[comm.Id]
	if !exists {
		(*c)[comm.Id] = Item{
			Data:       comm.Data,
			ExpireTime: time.Now().Add(ttl),
		}
		return nil
	}
	return fmt.Errorf("item already exists with key %s", comm.Id)
}

func (c *CacheData) GetData(comm CacheCommand) (*Item, error) {
	data, exists := (*c)[comm.Id]
	if !exists {
		return nil, fmt.Errorf("no data found at index %s", comm.Id)
	}
	return &data, nil
}

func (c *CacheData) UpdateData(comm CacheCommand) error {
	_, exists := (*c)[comm.Id]
	if !exists {
		return fmt.Errorf("unable to update data as key does not exist at %s", comm.Id)
	}
	(*c)[comm.Id] = Item{
		Data:       comm.Data,
		ExpireTime: time.Now().Add(ttl),
	}
	return nil
}

func (c *CacheData) DeleteData(comm CacheCommand) error {
	_, exists := (*c)[comm.Id]
	if !exists {
		return fmt.Errorf("unable to update data as key does not exist at %s", comm.Id)
	}
	delete(*c, comm.Id)
	return nil
}
