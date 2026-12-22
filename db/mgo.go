package db

import (
	"net/url"
	"strings"
	"time"

	"gopkg.in/mgo.v2"
	"gopkg.in/mgo.v2/bson"
)

type Config struct {
	Hosts []string
	// AuthSource Specify the database name associated with the user’s credentials.
	// authSource defaults to the database specified in the connection string.
	AuthSource string
	UserName   string
	Password   string
	Database   string
	Timeout    time.Duration // second
}

type Mdb struct {
	*Config
	*mgo.Session
}

func NewMdb(c *Config) (*Mdb, error) {
	m := &Mdb{
		Config: c,
	}
	return m, m.connect()
}

func (m *Mdb) connect() error {
	// connectionString: [mongodb://][user:pass@]host1[:port1][,host2[:port2],...][/database][?options]
	// via: https://docs.mongodb.com/manual/reference/connection-string/
	connectionString := strings.Join(m.Hosts, ",")
	if len(m.UserName) > 0 && len(m.Password) > 0 {
		connectionString = m.UserName + ":" + url.QueryEscape(m.Password) + "@" + connectionString
	}

	if len(m.Database) > 0 {
		connectionString += "/" + m.Database
	}

	if len(m.AuthSource) > 0 {
		connectionString += "?authSource=" + m.AuthSource
	}

	session, err := mgo.DialWithTimeout(connectionString, m.Timeout)
	if err != nil {
		return err
	}

	m.Session = session
	return nil
}

func (m *Mdb) WithC(collection string, job func(*mgo.Collection) error) error {
	s := m.New()
	err := job(s.DB(m.Database).C(collection))
	s.Close()
	return err
}

func (m *Mdb) Upsert(collection string, selector interface{}, change interface{}) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		_, err := c.Upsert(selector, change)
		return err
	})
}

func (m *Mdb) Insert(collection string, data ...interface{}) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		return c.Insert(data...)
	})
}

func (m *Mdb) FindId(collection string, id interface{}, result interface{}) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		return c.Find(bson.M{"_id": id}).One(result)
	})
}

func (m *Mdb) FindOne(collection string, query interface{}, result interface{}) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		return c.Find(query).One(result)
	})
}

func (m *Mdb) RemoveId(collection string, id interface{}) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		return c.RemoveId(id)
	})
}
