use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio_postgres::{Client, Config, NoTls};

use crate::Result;
use crate::state::{ObservedState, VIEWERS, columns_for};
use crate::trace::{QueryKind, TraceStep};

static LAB_COUNTER: AtomicU64 = AtomicU64::new(1);

pub fn pg_config(url: &str, application_name: &str) -> Result<Config> {
    let mut config: Config = url.parse()?;
    config.application_name(application_name);
    Ok(config)
}

pub async fn connect_client(url: &str, application_name: &str) -> Result<Client> {
    let config = pg_config(url, application_name)?;
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

pub struct Lab {
    pub schema: String,
    pub channel: String,
    admin: Client,
}

impl Lab {
    pub async fn create(url: &str) -> Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let count = LAB_COUNTER.fetch_add(1, Ordering::Relaxed);
        let schema = format!(
            "sync_lab_{}_{:x}_{}",
            std::process::id(),
            nanos & 0xffff_ffff_ffff,
            count
        );
        let channel = format!("{schema}_ch");
        let admin_app = format!("{schema}_admin");
        let admin = connect_client(url, &admin_app).await?;

        let sql = format!(
            "create schema {schema};
             create table {schema}.items (
                 id integer primary key,
                 group_key text not null,
                 value bigint not null,
                 version bigint not null
             );
             create table {schema}.groups (
                 group_key text primary key,
                 label text not null
             );
             create view {schema}.authorized_items with (security_barrier = true) as
                 select id, group_key, value, version from {schema}.items;
             create function {schema}.notify_items() returns trigger
             language plpgsql as $$
             begin
                 perform pg_notify('{channel}', NEW.group_key);
                 return NEW;
             end
             $$;
             create trigger notify_items after insert or update or delete
                 on {schema}.items for each row
                 execute function {schema}.notify_items();
             insert into {schema}.groups (group_key, label) values
                 ('alpha', 'A'), ('beta', 'B'), ('gamma', 'C');
             insert into {schema}.items (id, group_key, value, version)
             select g,
                    case when g <= 8 then 'alpha' when g <= 16 then 'beta' else 'gamma' end,
                    g * 10,
                    0
             from generate_series(1, 24) g;"
        );
        admin.batch_execute(&sql).await?;
        Ok(Self {
            schema,
            channel,
            admin,
        })
    }

    pub fn app_name(&self, suffix: &str) -> String {
        format!("{}_{}", self.schema, suffix)
    }

    pub fn query_sql(&self, kind: QueryKind) -> String {
        match kind {
            QueryKind::Simple => format!(
                "select id::text as id, group_key, value::text as value, version::text as version \
                 from {}.authorized_items where group_key = $1 order by authorized_items.id",
                self.schema
            ),
            QueryKind::Complex => format!(
                "select i.group_key, g.label, \
                        (count(*)::bigint)::text as rows, \
                        (coalesce(sum(i.value), 0)::bigint)::text as total, \
                        (max(i.version)::bigint)::text as version \
                 from {}.authorized_items i \
                 join {}.groups g on g.group_key = i.group_key \
                 where i.group_key = $1 \
                 group by i.group_key, g.label \
                 order by i.group_key",
                self.schema, self.schema
            ),
        }
    }

    pub async fn query_state(&self, kind: QueryKind, group: &str) -> Result<ObservedState> {
        query_client_state(&self.admin, &self.query_sql(kind), kind, group).await
    }

    pub async fn fresh_expected(&self, kind: QueryKind) -> Result<BTreeMap<usize, ObservedState>> {
        let mut expected = BTreeMap::new();
        for viewer in VIEWERS {
            let state = self.query_state(kind, viewer.group).await?;
            expected.insert(viewer.id, state);
        }
        Ok(expected)
    }

    pub async fn reset(&self) -> Result<()> {
        let sql = format!(
            "update {}.items set value = id * 10, version = 0",
            self.schema
        );
        self.admin.batch_execute(&sql).await?;
        Ok(())
    }

    pub async fn apply_step(&self, step: &TraceStep) -> Result<()> {
        let sql = format!(
            "update {}.items set value = $1, version = $2 where id = $3",
            self.schema
        );
        let id = step.id as i32;
        let updated = self
            .admin
            .execute(sql.as_str(), &[&step.value, &step.seq, &id])
            .await?;
        if updated != 1 {
            return Err(format!(
                "trace step {} updated {updated} rows for id {}",
                step.seq, step.id
            )
            .into());
        }
        Ok(())
    }

    pub async fn terminate_app(&self, application_name: &str) -> Result<u64> {
        let rows = self
            .admin
            .query(
                "select pg_terminate_backend(pid) from pg_stat_activity \
                 where application_name = $1 and pid <> pg_backend_pid()",
                &[&application_name],
            )
            .await?;
        let mut killed = 0u64;
        for row in rows {
            if row.try_get::<_, bool>(0).unwrap_or(false) {
                killed += 1;
            }
        }
        Ok(killed)
    }

    pub async fn cleanup(self) -> Result<()> {
        let sql = format!("drop schema if exists {} cascade", self.schema);
        self.admin.batch_execute(&sql).await?;
        Ok(())
    }
}

pub async fn query_client_state(
    client: &Client,
    sql: &str,
    kind: QueryKind,
    group: &str,
) -> Result<ObservedState> {
    let rows = client.query(sql, &[&group]).await?;
    let columns = columns_for(kind);
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut values = Vec::with_capacity(columns.len());
        for index in 0..columns.len() {
            values.push(row.try_get::<_, Option<String>>(index)?);
        }
        out.push(values);
    }
    Ok(ObservedState::new(columns, out))
}
