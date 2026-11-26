use std::sync::Arc;

use anyhow::Result;
use tokio::task::JoinSet;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use weftic::access::AccessStore;
use weftic::agent_engine::AgentEngine;
use weftic::config::{Config, model_provider::ChatModel};
use weftic::database::Database;
use weftic::draw::comfy::{Comfy, ComfyClient};
use weftic::draw::scheduler::DrawHandle;
use weftic::draw::workflow::Registry;
use weftic::media::MediaStore;
use weftic::memory::MemoryService;
use weftic::registry_channels;
use weftic::session::manager::SessionManager;
use weftic::session::resolver::SessionResolver;
use weftic::skills::SkillCatalog;
use weftic::system_prompt::SystemPromptManager;
use weftic::tools::ToolRouter;
use weftic::tools::attach::AttachTool;
use weftic::tools::close::CloseTaskTool;
use weftic::tools::cron::CronTool;
use weftic::tools::decline::DeclineTool;
use weftic::tools::dispatch::DispatchTool;
use weftic::tools::draw::{DrawImageTool, EditImageTool, ImageJobTool};
use weftic::tools::handback::HandbackTool;
use weftic::tools::ignore::IgnoreTool;
use weftic::tools::join_thread::JoinThreadTool;
use weftic::tools::memory::MemoryRecallTool;
use weftic::tools::read::{ReadThreadTool, ReadTriggerTool, ReadWorkerTool};
use weftic::tools::report::ReportTool;
use weftic::tools::resume::ResumeTaskTool;
use weftic::tools::skill::SkillTool;
use weftic::tools::watch::WatchTool;
use weftic::tools::web::{WebClient, WebFetchTool, WebSearchTool};
use weftic::worker::{WorkerManager, WorkerSettings};

/// Log to stderr, defaulting to `info`; override with `RUST_LOG`.
fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv()?;
    init_logging();

    info!("loading config");

    let config = Config::load()?;

    let probe = config.model_register.probe().await?;
    config.model_register.print_info(&probe);
    let model: Arc<dyn ChatModel> = Arc::new(config.model_register.resolve(&probe)?);

    let media = Arc::new(MediaStore::new(config.storage.media_dir())?);

    let swept = weftic::spill::sweep_workspaces(&config.workspace.base, &config.spill.settings());
    if swept > 0 {
        info!("pruned {swept} stale spill file(s)");
    }

    let database = Arc::new(Database::new(config.storage.db_path()).await?);
    // Messages a crashed turn had claimed are delivered once more rather than
    // lost: at-least-once is the promise the inbox makes.
    match database.restore_all_messages(None).await {
        Ok(restored) if restored > 0 => {
            info!("{restored} message(s) left claimed by a previous run were put back")
        }
        Ok(_) => {}
        Err(error) => tracing::warn!("restoring claimed messages failed: {error:#}"),
    }
    // Before any channel starts: move old chat directories under the scoped
    // layout and archive what cannot be attributed.
    weftic::migration::migrate_workspaces(&config.workspace.base, &database).await?;
    let rooms = weftic::workspace::sweep_worker_rooms(&config.workspace.base);
    if rooms > 0 {
        info!("removed {rooms} stale worker scratch directories");
    }
    match database.forget_missing_media().await {
        Ok(gone) if !gone.is_empty() => info!(
            "forgot {count} media row(s) whose bytes are gone",
            count = gone.len()
        ),
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "could not reconcile the media ledger with the store"),
    }
    match weftic::media::download::backfill_digests(&database).await {
        Ok(filled) if filled > 0 => {
            info!("hashed {filled} media file(s) stored before content addressing")
        }
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "could not hash the media store"),
    }
    match database.interrupt_orphaned_workers().await {
        Ok(0) => {}
        Ok(count) => info!("closed {count} worker(s) left running by the previous process"),
        Err(error) => tracing::warn!(%error, "could not reconcile orphaned workers"),
    }
    if let Err(error) = weftic::jobs::global().attach((*database).clone()).await {
        tracing::warn!(%error, "could not attach the job registry to the database");
    }
    // The access gate lives in the database; `[access]` only seeds an empty
    // table on first boot, so an edit through the webui survives a restart.
    if database.access_rules().await?.is_empty() {
        let seeded = database.seed_access_rules(&config.access).await?;
        if seeded {
            info!("seeded the access rules from [access]");
        }
    }
    let access = Arc::new(AccessStore::new(database.access_policy().await?));

    let downloads =
        weftic::media::download::MediaDownloads::new(media.clone(), database.clone(), 4);
    let webui = config.webui.enabled.then(|| {
        let db = database.clone();
        let media = media.clone();
        let access = access.clone();
        let webui_config = config.webui.clone();
        tokio::spawn(async move {
            if let Err(error) = weftic::webui::serve(db, media, access, &webui_config).await {
                tracing::error!(%error, "webui server stopped");
            }
        })
    });
    let workers = config.super_agent.enabled.then(|| {
        WorkerManager::new(
            database.clone(),
            config.workspace.base.clone(),
            WorkerSettings::from(&config.worker),
            config.clock,
        )
    });

    // Shared with the cron runtime: storing a job wakes the ticker, so a job
    // due in three seconds does not wait for the cap.
    let cron_wake = Arc::new(tokio::sync::Notify::new());

    // The draw queue is one long-lived actor, not a per-call render: a ComfyUI
    // run outlives any turn, so the tools enqueue a job and read it back.
    let drawing = if config.draw.enabled {
        let registry = Arc::new(Registry::load(
            &config.draw.workflows,
            &config.draw.default_style,
        )?);
        let client: Arc<dyn Comfy> = Arc::new(ComfyClient::new(&config.draw.base_url)?);
        let (events, receiver) = tokio::sync::mpsc::channel(64);
        let base = config.draw.base_url.clone();
        tokio::spawn(async move {
            weftic::draw::comfy::watch(&base, events).await;
        });
        let handle = DrawHandle::spawn(
            client.clone(),
            registry.clone(),
            config.draw.clone(),
            Some(receiver),
        );
        info!(
            "drawing: {} workflow(s) from {}, comfy at {}",
            registry.styles().len(),
            config.draw.workflows.display(),
            config.draw.base_url
        );
        Some((handle, registry, client))
    } else {
        None
    };

    // Read once at boot: the prompt lists the catalog, so it is part of the
    // prefix the model caches. A missing directory is an empty catalog.
    let skills = if config.skills.enabled {
        Arc::new(SkillCatalog::load(
            &config.skills.dir,
            config.skills.max_bytes,
        )?)
    } else {
        Arc::new(SkillCatalog::empty())
    };
    if !skills.is_empty() {
        info!(
            "skills: {} from {}",
            skills.len(),
            config.skills.dir.display()
        );
    }

    let mut tool_router = ToolRouter::new();
    tool_router.register_builtin_tools()?;
    if let Some(workers) = &workers {
        tool_router.register(DispatchTool::new(workers.clone(), config.web.enabled))?;
        tool_router.register(AttachTool::new(workers.clone()))?;
        tool_router.register(JoinThreadTool::new(workers.clone()))?;
        tool_router.register(ReportTool::new(workers.clone()))?;
        tool_router.register(HandbackTool::new(workers.clone()))?;
        tool_router.register(DeclineTool::new(workers.clone()))?;
        tool_router.register(ResumeTaskTool::new(workers.clone()))?;
        tool_router.register(CloseTaskTool::new(workers.clone()))?;
        tool_router.register(CronTool::with_wake(
            database.clone(),
            config.clock,
            cron_wake.clone(),
        ))?;
    }
    if config.super_agent.enabled {
        tool_router.register(ReadTriggerTool::new(database.clone()))?;
        tool_router.register(ReadThreadTool::new(database.clone()))?;
        tool_router.register(ReadWorkerTool::new(database.clone()))?;
        tool_router.register(MemoryRecallTool::new(database.clone()))?;
        tool_router.register(IgnoreTool::new(database.clone()))?;
    }
    if config.reply_decision.enabled {
        tool_router.register(WatchTool::new(
            database.clone(),
            config.reply_decision.clone(),
        ))?;
    }
    if config.web.enabled {
        let web = Arc::new(WebClient::new(&config.web)?);
        if config.web.search {
            tool_router.register(WebSearchTool::new(web.clone()))?;
        }
        if config.web.fetch {
            tool_router.register(WebFetchTool::new(web))?;
        }
    }
    if let Some((handle, registry, client)) = drawing {
        tool_router.register(DrawImageTool::new(
            handle.clone(),
            registry.clone(),
            config.draw.clone(),
        ))?;
        tool_router.register(EditImageTool::new(
            handle.clone(),
            registry,
            config.draw.clone(),
            client,
        ))?;
        tool_router.register(ImageJobTool::new(handle))?;
    }
    if !skills.is_empty() {
        tool_router.register(SkillTool::new(skills.clone()))?;
    }

    let channel_templates = config.channel_templates()?;

    let mut template_names: Vec<String> = channel_templates
        .values()
        .flat_map(|templates| templates.names().map(str::to_string))
        .collect();
    if config.super_agent.enabled {
        template_names.push(config.super_agent.template.clone());
        template_names.push(config.worker.template.clone());
    }

    let system_prompt_manager =
        SystemPromptManager::new(&config.system_prompt, template_names)?.with_skills(&skills);

    let engine = Arc::new(
        AgentEngine::new(
            model,
            media.clone(),
            tool_router,
            system_prompt_manager,
            config.engine.max_iterations,
            config.budget.clone(),
        )
        .with_spill(config.spill.settings())
        .with_turn_timeout(config.engine.turn_timeout())
        .with_stream_idle(config.engine.stream_idle())
        .with_retries(config.engine.max_retries)
        .with_retry_backoff(config.engine.retry_backoff())
        .with_database(database.clone()),
    );
    engine.init()?;
    if let Some(workers) = &workers {
        workers.attach_engine(engine.clone())?;
        if let Err(error) = workers.reconcile_scopes().await {
            tracing::warn!(%error, "could not re-anchor sleeping workers");
        }
    }

    // One background service closes every scope's pending window into a
    // segment. It is best effort by design: a failing distill only logs, and
    // the window stays pending for the next tick.
    if config.memory.enabled {
        let service = MemoryService::new(database.clone(), engine.model(), config.memory.clone());
        tokio::spawn(service.run());
        info!(
            "memory: closing segments every {}s (after {} events or {}s idle)",
            config.memory.tick_secs, config.memory.segment_events, config.memory.idle_secs
        );
    }

    info!("model-facing timestamps use {}", config.clock.label());

    let registry = registry_channels(&config).await?;

    if registry.is_empty() {
        if webui.is_some() {
            warn!("no channel is running; serving the webui only (ctrl-c to stop)");
            tokio::signal::ctrl_c().await?;
            if let Some(server) = &webui {
                server.abort();
            }
            database.close();
            return Ok(());
        }
        warn!(
            "no channel is running; nothing to do (enable one with `enabled = true` under [channels.*])"
        );
        return Ok(());
    }

    let resolver = SessionResolver::with_access_store(
        config.workspace.base.clone(),
        channel_templates,
        registry.clone(),
        config.permissions.clone(),
        access,
    )
    .with_admin(config.admin.enabled);
    // One router per scope, started on demand: an event for a scope nobody has
    // written to yet is what creates that scope's router.
    let routers = config.super_agent.enabled.then(|| {
        Arc::new(weftic::router::RouterRegistry::new(
            engine.clone(),
            database.clone(),
            registry.clone(),
            config.super_agent.clone(),
            config.workspace.base.clone(),
            config.clock,
            weftic::router::RouterOptions {
                reply_decision: config
                    .reply_decision
                    .enabled
                    .then(|| config.reply_decision.clone()),
                memory: config.memory.clone(),
            },
        ))
    });
    if let (Some(workers), Some(routers)) = (&workers, &routers) {
        workers.attach_router(routers.clone())?;
    }

    // One ticker fires the jobs the router stored, whichever channel they
    // report into. It needs both halves of the pair, so it only starts when the
    // super-agent and its router are configured.
    if config.cron.enabled
        && let (Some(workers), Some(routers)) = (&workers, &routers)
    {
        let crons = Arc::new(weftic::cron_runtime::CronRuntime::with_wake(
            database.clone(),
            workers.clone(),
            Some(routers.clone()),
            config.workspace.base.clone(),
            config.clock,
            weftic::cron_runtime::CronSettings::from(&config.cron),
            cron_wake.clone(),
        ));
        tokio::spawn(crons.run());
    } else if !config.super_agent.enabled {
        tracing::info!("cron: no ticker, [super_agent] is disabled");
    }

    let mut manager = SessionManager::new(
        engine,
        resolver,
        "main",
        database.clone(),
        media,
        config.clock,
    );
    manager = manager.with_downloads(downloads.clone());
    if let Some(routers) = routers {
        manager = manager.with_router(routers);
    }
    if let Some(workers) = &workers {
        manager = manager.with_workers(workers.clone());
    }
    if config.reply_decision.enabled {
        manager = manager.with_reply_decision(config.reply_decision.clone());
    }
    if config.thread_judge.enabled {
        manager = manager.with_thread_judge(config.thread_judge.clone());
    }
    let manager = Arc::new(manager);

    // Each channel's inbound loop gets its own task, so one slow channel can't
    // stall the others.
    let mut drivers = JoinSet::new();
    for driver in registry.inbound_drivers() {
        let manager = manager.clone();
        drivers.spawn(async move { driver.run(manager).await });
    }

    let outcome = tokio::select! {
        // Fail fast: a channel driver stopping on its own is not a normal exit
        // (the gateway is meant to run forever), so it fails the whole process.
        result = async {
            match drivers.join_next().await {
                Some(Ok(Ok(()))) => Err(anyhow::anyhow!("a channel driver exited unexpectedly")),
                Some(Ok(Err(error))) => Err(error),
                Some(Err(join_error)) => Err(anyhow::Error::new(join_error)),
                None => Ok(()),
            }
        } => result,
        _ = tokio::signal::ctrl_c() => {
            info!("shutdown signal received; stopping channels");
            Ok::<(), anyhow::Error>(())
        }
    };

    info!("stopping channels");
    drivers.shutdown().await;
    info!("draining in-flight turns");
    manager.shutdown().await;
    if let Some(server) = &webui {
        server.abort();
    }
    info!("closing database");
    database.close();

    outcome
}
