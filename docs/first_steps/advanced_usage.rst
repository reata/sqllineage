**************
Advanced Usage
**************

Multiple SQL Statements
=======================

Lineage is combined from multiple SQL statements, with intermediate tables identified

.. code-block:: bash

    $ sqllineage -e "insert into db1.table1 select * from db2.table2; insert into db3.table3 select * from db1.table1;"
    Statements(#): 2
    Source Tables:
        db2.table2
    Target Tables:
        db3.table3
    Intermediate Tables:
        db1.table1


Verbose Lineage Result
======================

And if you want to see lineage for each SQL statement, just toggle verbose option

.. code-block:: bash

    $ sqllineage -v -e "insert into db1.table1 select * from db2.table2; insert into db3.table3 select * from db1.table1;"
    Statement #1: insert into db1.table1 select * from db2.table2;
        table read: [Table: db2.table2]
        table write: [Table: db1.table1]
        table cte: []
        table drop: []
        table rename: []
    Statement #2: insert into db3.table3 select * from db1.table1;
        table read: [Table: db1.table1]
        table write: [Table: db3.table3]
        table cte: []
        table drop: []
        table rename: []
    ==========
    Summary:
    Statements(#): 2
    Source Tables:
        db2.table2
    Target Tables:
        db3.table3
    Intermediate Tables:
        db1.table1


Dialect-Awareness Lineage
=========================
By default, sqllineage use `ansi` dialect to parse and validate your SQL. However, some SQL syntax you take for granted
in daily life might not be in ANSI standard. In addition, different SQL dialects have different set of SQL keywords,
further weakening sqllineage's capabilities when keyword used as table name or column name. To get the most out of
sqllineage, we strongly encourage you to pass the dialect to assist the lineage analyzing.

Take below example, `INSERT OVERWRITE` statement is only supported by big data solutions like Hive/SparkSQL, and `MAP`
is a reserved keyword in Hive thus can not be used as table name while it is not for SparkSQL. Both ansi and hive dialect
tell you this causes syntax error and sparksql gives the correct result:

.. code-block:: bash

    $ sqllineage -e "insert overwrite table map select * from foo"
    ...
    sqllineage.exceptions.InvalidSyntaxException: This SQL statement is unparsable, please check potential syntax error for SQL

    $ sqllineage -e "insert overwrite table map select * from foo" --dialect=hive
    ...
    sqllineage.exceptions.InvalidSyntaxException: This SQL statement is unparsable, please check potential syntax error for SQL

    $ sqllineage -e "insert overwrite table map select * from foo" --dialect=sparksql
    Statements(#): 1
    Source Tables:
        <default>.foo
    Target Tables:
        <default>.map


Use `sqllineage \-\-dialects` to see all available dialects.


Column-Level Lineage
====================

We also support column level lineage in command line interface, set level option to column, all column lineage path
will be printed.

.. code-block:: sql

    INSERT INTO foo
    SELECT a.col1,
           b.col1     AS col2,
           c.col3_sum AS col3,
           col4,
           d.*
    FROM bar a
             JOIN baz b
                  ON a.id = b.bar_id
             LEFT JOIN (SELECT bar_id, sum(col3) AS col3_sum
                        FROM qux
                        GROUP BY bar_id) c
                       ON a.id = c.bar_id
             CROSS JOIN quux d;

    INSERT INTO corge
    SELECT a.col1,
           a.col2 + b.col2 AS col2
    FROM foo a
             LEFT JOIN grault b
                  ON a.col1 = b.col1;


Suppose this sql is stored in a file called test.sql

.. code-block:: bash

    $ sqllineage -f test.sql -l column
    <default>.corge.col1 <- <default>.foo.col1 <- <default>.bar.col1
    <default>.corge.col2 <- <default>.foo.col2 <- <default>.baz.col1
    <default>.corge.col2 <- <default>.grault.col2
    <default>.foo.* <- <default>.quux.*
    <default>.foo.col3 <- c.col3_sum <- <default>.qux.col3
    <default>.foo.col4 <- col4


MetaData-Awareness Lineage
==========================

By observing the column lineage generated from previous step, you'll possibly notice that:

1. `<default>.foo.* <- <default>.quux.*`: the wildcard is not expanded.
2. `<default>.foo.col4 <- col4`: col4 is not assigned with source table.

It's not perfect because we don't know the columns encoded in `*` of table `quux`. Likewise, given the context,
col4 could be coming from `bar`, `baz` or `quux`. Without metadata, this is the best sqllineage can do.

User can optionally provide the metadata information to sqllineage to improve the lineage result.

Suppose all the tables are created in sqlite database with a file called `db.db`. In particular,
tables `baz` and `quux` are created with the following schema:

.. code-block:: bash

    sqlite3 db.db 'CREATE TABLE IF NOT EXISTS baz (bar_id int, col1 int, col4 int)';
    sqlite3 db.db 'CREATE TABLE IF NOT EXISTS quux (quux_id int, col5 int, col6 int)';

Now given the same SQL, column lineage is fully resolved.

.. code-block:: bash

    $ SQLLINEAGE_DEFAULT_SCHEMA=main sqllineage -f test.sql -l column --sqlalchemy_url=sqlite:///db.db
    main.corge.col1 <- main.foo.col1 <- main.bar.col1
    main.corge.col2 <- main.foo.col2 <- main.baz.col1
    main.corge.col2 <- main.grault.col2
    main.foo.col3 <- c.col3_sum <- main.qux.col3
    main.foo.col4 <- main.baz.col4
    main.foo.col5 <- main.quux.col5
    main.foo.col6 <- main.quux.col6
    main.foo.quux_id <- main.quux.quux_id

The default schema name in sqlite is called `main`, we have to specify here because the tables in SQL file are unqualified.

SQLLineage leverages `sqlalchemy`_ to retrieve metadata from different SQL databases.
Check for more details on SQLLineage `MetaData`_.


.. _sqlalchemy: https://github.com/sqlalchemy/sqlalchemy
.. _MetaData: https://sqllineage.readthedocs.io/en/latest/gear_up/metadata.html


OpenLineage Export
==================

The lineage result can be exported as an `OpenLineage`_ RunEvent in JSON. The event conforms to the OpenLineage
spec 2-0-2 JSON schema, so it can be fed to backends that accept OpenLineage events, like `Marquez`_ or Google
Cloud Dataplex. How each backend displays it, especially column-level lineage, may vary.

Suppose this sql is stored in a file called daily_sales.sql

.. code-block:: sql

    INSERT INTO analytics.daily_sales
    SELECT o.order_date, sum(o.amount) AS total_amount
    FROM sales.orders o
    GROUP BY o.order_date;

.. code-block:: bash

    $ sqllineage -f daily_sales.sql --openlineage --ol-namespace postgres://db.example.com:5432
    {
      "eventType": "COMPLETE",
      "eventTime": "2026-11-28T05:32:08.113982+00:00",
      "producer": "https://github.com/reata/sqllineage/tree/v1.5.9",
      "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
      "run": {
        "runId": "8c97e658-e552-4db5-961c-45a140916f43",
        "facets": {}
      },
      "job": {
        "namespace": "postgres://db.example.com:5432",
        "name": "daily_sales",
        "facets": {
          "sql": {
            "_producer": "https://github.com/reata/sqllineage/tree/v1.5.9",
            "_schemaURL": "https://openlineage.io/spec/facets/1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet",
            "query": "INSERT INTO analytics.daily_sales\nSELECT o.order_date, sum(o.amount) AS total_amount\nFROM sales.orders o\nGROUP BY o.order_date;\n",
            "dialect": "ansi"
          }
        }
      },
      "inputs": [
        {
          "namespace": "postgres://db.example.com:5432",
          "name": "sales.orders",
          "facets": {}
        }
      ],
      "outputs": [
        {
          "namespace": "postgres://db.example.com:5432",
          "name": "analytics.daily_sales",
          "facets": {
            "columnLineage": {
              "_producer": "https://github.com/reata/sqllineage/tree/v1.5.9",
              "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
              "fields": {
                "order_date": {
                  "inputFields": [
                    {
                      "namespace": "postgres://db.example.com:5432",
                      "name": "sales.orders",
                      "field": "order_date"
                    }
                  ]
                },
                "total_amount": {
                  "inputFields": [
                    {
                      "namespace": "postgres://db.example.com:5432",
                      "name": "sales.orders",
                      "field": "amount"
                    }
                  ]
                }
              }
            }
          }
        }
      ]
    }

A few things to note:

1. Source tables become the inputs, and target tables become the outputs. Intermediate tables in multi-statement SQL
   are left out, while column lineage is traced through them end to end.
2. Column-level lineage, where available, goes into the ``columnLineage`` facet of each output dataset. Without
   metadata, an unresolved wildcard is exported as a field named ``*``, and a column whose source table can't be
   determined is left out. Provide metadata as described above to resolve both.
3. Datasets are named ``schema.table``, or just ``table`` when the schema is unknown. Set ``SQLLINEAGE_DEFAULT_SCHEMA``
   to qualify unqualified tables. Paths with a URI scheme carry their own namespace, like namespace ``s3://bucket`` and
   name ``path/to/file`` for ``s3://bucket/path/to/file``.
4. ``--ol-namespace`` defaults to ``default``. ``--ol-job`` defaults to the SQL file name without extension, or
   ``sqllineage`` for SQL from the command line.
5. The full SQL text is included in the ``sql`` job facet, including any literal values in it. Review the SQL before
   sending the event outside your organization if it may contain sensitive values.
6. SQLLineage only builds the event. To send it, POST the JSON to your backend's lineage endpoint, or use the
   `OpenLineage Python client`_.

The same event is available in Python via :meth:`sqllineage.runner.LineageRunner.to_openlineage`, which also lets you
set the run ID, event type, event time and a job namespace that differs from the dataset namespace. Since SQLLineage
analyzes SQL statically rather than observing an actual run, the event defaults to type ``COMPLETE`` with a random run
ID. If you want to report an actual run's lifecycle, pass the same ``run_id`` with ``event_type="START"`` and then a
terminal event type.

.. _OpenLineage: https://openlineage.io
.. _Marquez: https://marquezproject.ai
.. _OpenLineage Python client: https://openlineage.io/docs/client/python


Lineage Visualization
=====================

One more cool feature, if you want a graph visualization for the lineage result, toggle graph-visualization option

Still using the above SQL file:

.. code-block:: bash

    sqllineage -g -f test.sql

A webserver will be started, showing DAG representation of the lineage result in browser.

Table-Level Lineage:

.. image:: ../_static/table.jpg
   :alt: Table lineage visualization

Column-Level Lineage:

.. image:: ../_static/column.jpg
   :alt: Column lineage visualization
