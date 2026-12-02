using MySqlConnector;
using Oxide.Core.Database;
using Oxide.Core.Libraries;
using Oxide.Core.Plugins;
using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;

namespace Oxide.Core.MySql.Libraries
{
    public class MySql : Library, IDatabaseProvider
    {
        public override bool IsGlobal => false;

        private readonly Queue<MySqlQuery> _queue = new Queue<MySqlQuery>();
        private readonly object _syncroot = new object();
        private readonly AutoResetEvent _workevent = new AutoResetEvent(false);
        private readonly HashSet<Connection> _runningConnections = new HashSet<Connection>();
        private readonly Dictionary<string, Dictionary<string, Connection>> _connections = new Dictionary<string, Dictionary<string, Connection>>();
        private readonly Thread _worker;
        private readonly Dictionary<Plugin, Event.Callback<Plugin, PluginManager>> _pluginRemovedFromManager;
        private bool _running = true;

        /// <summary>
        /// Represents a single MySqlQuery instance
        /// </summary>
        public class MySqlQuery
        {
            /// <summary>
            /// Gets the callback delegate
            /// </summary>
            public Action<List<Dictionary<string, object>>> Callback { get; internal set; }

            /// <summary>
            /// Gets the callback delegate
            /// </summary>
            public Action<int> CallbackNonQuery { get; internal set; }

            /// <summary>
            /// Gets the sql
            /// </summary>
            public Sql Sql { get; internal set; }

            /// <summary>
            /// Gets the connection
            /// </summary>
            public Connection Connection { get; internal set; }

            /// <summary>
            /// Gets the non query
            /// </summary>
            public bool NonQuery { get; internal set; }

            private MySqlCommand _cmd;
            private MySqlConnection _connection;

            private void Cleanup()
            {
                if (_cmd != null)
                {
                    _cmd.Dispose();
                    _cmd = null;
                }
                _connection = null;
            }

            public bool Handle()
            {
                List<Dictionary<string, object>> list = null;
                int nonQueryResult = 0;
                long lastInsertRowId = 0L;
                try
                {
                    if (Connection == null)
                    {
                        throw new Exception("Connection is null");
                    }

                    _connection = (MySqlConnection)Connection.Con;
                    if (_connection.State == ConnectionState.Closed)
                    {
                        _connection.Open();
                    }

                    _cmd = _connection.CreateCommand();
                    _cmd.CommandTimeout = 120;
                    _cmd.CommandText = Sql.SQL;
                    Sql.AddParams(_cmd, Sql.Arguments, "@");

                    if (NonQuery)
                    {
                        nonQueryResult = _cmd.ExecuteNonQuery();
                    }
                    else
                    {
                        using (MySqlDataReader reader = _cmd.ExecuteReader())
                        {
                            list = new List<Dictionary<string, object>>();
                            while (reader.Read())
                            {
                                if (Connection.ConnectionPersistent && (Connection.Con.State == ConnectionState.Closed || Connection.Con.State == ConnectionState.Broken))
                                {
                                    break;
                                }

                                var dict = new Dictionary<string, object>();
                                for (int i = 0; i < reader.FieldCount; i++)
                                {
                                    dict.Add(reader.GetName(i), reader.GetValue(i));
                                }

                                list.Add(dict);
                            }
                        }
                    }

                    lastInsertRowId = _cmd.LastInsertedId;
                    Cleanup();
                }
                catch (Exception ex)
                {
                    string message = "MySql handle raised an exception";
                    if (Connection?.Plugin != null)
                    {
                        message += $" in '{Connection.Plugin.Name} v{Connection.Plugin.Version}' plugin";
                    }

                    Interface.Oxide.LogException(message, ex);
                    Cleanup();
                }

                Interface.Oxide.NextTick(() =>
                {
                    Connection?.Plugin?.TrackStart();
                    try
                    {
                        if (Connection != null)
                        {
                            Connection.LastInsertRowId = lastInsertRowId;
                        }

                        if (!NonQuery)
                        {
                            Callback(list);
                        }
                        else
                        {
                            CallbackNonQuery?.Invoke(nonQueryResult);
                        }
                    }
                    catch (Exception ex)
                    {
                        string message = "MySql command callback raised an exception";
                        if (Connection?.Plugin != null)
                        {
                            message += $" in '{Connection.Plugin.Name} v{Connection.Plugin.Version}' plugin";
                        }

                        Interface.Oxide.LogException(message, ex);
                    }

                    Connection?.Plugin?.TrackEnd();
                });
                return true;
            }
        }

        public MySql()
        {
            _pluginRemovedFromManager = new Dictionary<Plugin, Event.Callback<Plugin, PluginManager>>();
            _worker = new Thread(Worker);
            _worker.Start();
        }

        /// <summary>
        /// The worker thread method
        /// </summary>
        private void Worker()
        {
            while (_running || _queue.Count > 0)
            {
                MySqlQuery query = null;
                List<Connection> idle = null;
                lock (_syncroot)
                {
                    if (_queue.Count > 0)
                    {
                        query = _queue.Dequeue();
                    }
                    else
                    {
                        foreach (Connection connection in _runningConnections)
                        {
                            if (connection != null && !connection.ConnectionPersistent)
                            {
                                if (idle == null)
                                {
                                    idle = new List<Connection>();
                                }

                                Forget(connection);
                                idle.Add(connection);
                            }
                        }

                        _runningConnections.Clear();
                    }
                }

                if (idle != null)
                {
                    foreach (Connection connection in idle)
                    {
                        connection.Con?.Close();
                    }

                    Interface.Oxide.NextTick(() =>
                    {
                        foreach (Connection connection in idle)
                        {
                            Plugin plugin = connection.Plugin;
                            connection.Plugin = null;
                            Unhook(plugin);
                        }
                    });
                }

                if (query != null)
                {
                    query.Handle();
                    //if (!query.Handle()) continue;
                    if (query.Connection != null)
                    {
                        _runningConnections.Add(query.Connection);
                    }
                    //lock (_syncroot) _queue.Dequeue();
                }
                else if (_running)
                {
                    _workevent.WaitOne();
                }
            }
        }

        [LibraryFunction("OpenDb")]
        public Connection OpenDb(string host, int port, string database, string user, string password, Plugin plugin, bool persistent = false)
        {
            // MySQL 8.0+ compatibility for newer target frameworks
            return OpenDb($"Server={host};Port={port};Database={database};User={user};Password={password};Pooling=false;default command timeout=120;Allow Zero Datetime=true;SslMode=Disabled;AllowPublicKeyRetrieval=true;CharSet=utf8mb4;", plugin, persistent);
        }

        public Connection OpenDb(string conStr, Plugin plugin, bool persistent = false)
        {
            Connection connection;
            lock (_syncroot)
            {
                Dictionary<string, Connection> connections;
                if (!_connections.TryGetValue(plugin?.Name ?? "null", out connections))
                {
                    _connections[plugin?.Name ?? "null"] = connections = new Dictionary<string, Connection>();
                }

                if (connections.TryGetValue(conStr, out connection))
                {
                    Interface.Oxide.LogWarning("There is already an open connection, using existing connection instead...");
                }
                else
                {
                    connection = new Connection(conStr, persistent)
                    {
                        Plugin = plugin,
                        Con = new MySqlConnection(conStr)
                    };
                    connections[conStr] = connection;
                }
            }

            if (plugin != null)
            {
                Hook(plugin);
            }

            return connection;
        }

        private void OnRemovedFromManager(Plugin sender, PluginManager manager)
        {
            lock (_syncroot)
            {
                Dictionary<string, Connection> connections;
                if (_connections.TryGetValue(sender.Name, out connections))
                {
                    foreach (var connection in connections)
                    {
                        if (connection.Value.Plugin != sender)
                        {
                            continue;
                        }

                        if (connection.Value.Con?.State != ConnectionState.Closed)
                        {
                            Interface.Oxide.LogWarning("Unclosed MySQL connection from plugin '{0}', closing...", sender.Name);
                        }

                        connection.Value.Con?.Close();
                        connection.Value.Plugin = null;
                    }

                    _connections.Remove(sender.Name);
                }
            }

            Event.Callback<Plugin, PluginManager> event_callback;
            lock (_syncroot)
            {
                if (_pluginRemovedFromManager.TryGetValue(sender, out event_callback))
                {
                    _pluginRemovedFromManager.Remove(sender);
                }
            }

            event_callback?.Remove();
        }

        [LibraryFunction("CloseDb")]
        public void CloseDb(Connection db)
        {
            if (db == null)
            {
                return;
            }

            lock (_syncroot)
            {
                Forget(db);
            }

            Unhook(db.Plugin);
            db.Con?.Close();
            db.Plugin = null;
        }

        private void Forget(Connection db)
        {
            string name = db.Plugin?.Name ?? "null";
            Dictionary<string, Connection> connections;
            Connection current;
            if (_connections.TryGetValue(name, out connections) &&
                connections.TryGetValue(db.ConnectionString, out current) && current == db)
            {
                connections.Remove(db.ConnectionString);
                if (connections.Count == 0)
                {
                    _connections.Remove(name);
                }
            }
        }

        private void Unhook(Plugin plugin)
        {
            if (plugin == null)
            {
                return;
            }

            Event.Callback<Plugin, PluginManager> event_callback = null;
            lock (_syncroot)
            {
                if (!_connections.ContainsKey(plugin.Name) && _pluginRemovedFromManager.TryGetValue(plugin, out event_callback))
                {
                    _pluginRemovedFromManager.Remove(plugin);
                }
                else
                {
                    event_callback = null;
                }
            }

            event_callback?.Remove();
        }

        private void Hook(Plugin plugin)
        {
            lock (_syncroot)
            {
                if (_pluginRemovedFromManager.ContainsKey(plugin))
                {
                    return;
                }
            }

            Event.Callback<Plugin, PluginManager> event_callback = plugin.OnRemovedFromManager.Add(OnRemovedFromManager);
            lock (_syncroot)
            {
                if (!_pluginRemovedFromManager.ContainsKey(plugin))
                {
                    _pluginRemovedFromManager[plugin] = event_callback;
                    return;
                }
            }

            event_callback.Remove();
        }

        [LibraryFunction("NewSql")]
        public Sql NewSql()
        {
            return Sql.Builder;
        }

        [LibraryFunction("Query")]
        public void Query(Sql sql, Connection db, Action<List<Dictionary<string, object>>> callback)
        {
            MySqlQuery query = new MySqlQuery
            {
                Sql = sql,
                Connection = db,
                Callback = callback
            };
            lock (_syncroot)
            {
                _queue.Enqueue(query);
            }

            _workevent.Set();
        }

        [LibraryFunction("ExecuteNonQuery")]
        public void ExecuteNonQuery(Sql sql, Connection db, Action<int> callback = null)
        {
            MySqlQuery query = new MySqlQuery
            {
                Sql = sql,
                Connection = db,
                CallbackNonQuery = callback,
                NonQuery = true
            };
            lock (_syncroot)
            {
                _queue.Enqueue(query);
            }

            _workevent.Set();
        }

        [LibraryFunction("Insert")]
        public void Insert(Sql sql, Connection db, Action<int> callback = null)
        {
            ExecuteNonQuery(sql, db, callback);
        }

        [LibraryFunction("Update")]
        public void Update(Sql sql, Connection db, Action<int> callback = null)
        {
            ExecuteNonQuery(sql, db, callback);
        }

        [LibraryFunction("Delete")]
        public void Delete(Sql sql, Connection db, Action<int> callback = null)
        {
            ExecuteNonQuery(sql, db, callback);
        }

        public override void Shutdown()
        {
            _running = false;
            _workevent.Set();
            _worker.Join();
        }
    }
}
