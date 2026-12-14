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
use weftic::ticket::ThreadMemoryService;
use weftic::tools::ToolRouter;
use weftic::tools::draw::{DrawImageTool, EditImageTool, ImageJobTool};
use weftic::tools::report::ReportTool;
use weftic::tools::service_status::ServiceStatusTool;
use weftic::tools::skill::SkillTool;
use weftic::tools::ticket_cron::TicketCronTool;
use weftic::tools::web::{WebClient, WebFetchTool, WebSearchTool};

/// Crates that narrate every connection: an HTTP/TLS/websocket handshake each.
/// A blanket `RUST_LOG=debug` drowns the gateway's own lines in them, so they
/// stay at `warn` unless `RUST_LOG` names them on purpose.
const CHATTY: [&str; 8] = [
    "hyper",
    "hyper_util",
    "reqwest",
    "tungstenite",
    "rustls",
    "rustls_platform_verifier",
    "h2",
    "want",
];

/// `RUST_LOG` decides everything, except that the chatty crates are pinned to
/// `warn` when the operator did not mention them. Naming one (for example
/// `hyper_util=debug`) always wins over the default.
fn log_filter(raw: &str) -> EnvFilter {
    let raw = raw.trim();
    let base = if raw.is_empty() { "info" } else { raw };
    let mut filter = EnvFilter::try_new(base).unwrap_or_else(|_| EnvFilter::new("info"));
    for target in CHATTY {
        if raw.contains(target) {
            continue;
        }
        if let Ok(directive) = format!("{target}=warn").parse() {
            filter = filter.add_directive(directive);
        }
    }
    filter
}

/// Log to stderr, defaulting to `info`; override with `RUST_LOG`.
fn init_logging() {
    let raw = std::env::var("RUST_LOG").unwrap_or_default();

    tracing_subscriber::fmt()
        .with_env_filter(log_filter(&raw))
        .with_writer(std::io::stderr)
        .init();
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv()?;
    init_logging();

    info!("loading config");

    let config = Config::load()?;
    weftic::clock::install(config.clock);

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
    // A channel's mime is a claim; the bytes are the verdict. Rows stored
    // before the ledger kept both get read once.
    match weftic::media::download::backfill_mimes(&database).await {
        Ok(relabelled) if relabelled > 0 => {
            info!("relabelled {relabelled} media file(s) from their header")
        }
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "could not read the media headers"),
    }
    // The sticker library files new messages as they arrive; the messages that
    // came before it existed are scanned once, so their platform labels seed the
    // buckets without another model call.
    match database.backfill_stickers().await {
        Ok(found) if found > 0 => info!("filed {found} sticker(s) from earlier messages"),
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "could not file the earlier stickers"),
    }
    // The emoji table grows between releases; rows filed before their emoji
    // joined it stay untagged forever unless the mapping is run again. This is
    // free — it reads the labels already stored, not a model.
    match database.reclassify_free_stickers().await {
        Ok(found) if found > 0 => info!("classified {found} sticker(s) from their free labels"),
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "could not re-read the free sticker labels"),
    }
    match database.interrupt_orphaned_workers().await {
        Ok(0) => {}
        Ok(count) => info!("closed {count} worker(s) left running by the previous process"),
        Err(error) => tracing::warn!(%error, "could not reconcile orphaned workers"),
    }
    if let Err(error) = weftic::jobs::global().attach((*database).clone()).await {
        tracing::warn!(%error, "could not attach the job registry to the database");
    }
    // `[access]` is a declaration: reconcile it into the table on every start,
    // so the file can both grant and withdraw a rule, while rows the operator
    // added in the webui (`source = 'ui'`) are left alone. The table is then
    // the single source the gate and the webui read, cells included.
    let reconciled = database.reconcile_access_rules(&config.access).await?;
    if reconciled.inserted > 0 || reconciled.removed > 0 {
        info!(
            inserted = reconciled.inserted,
            removed = reconciled.removed,
            "reconciled the access rules from [access]"
        );
    }
    let access = Arc::new(AccessStore::new(database.access_policy().await?));

    // `[people]` is also a declaration. Config-owned links are reconciled into
    // `persons` so the WebUI can show the configured names; a link claimed in
    // the WebUI (`source = manual`) is never overwritten by the config.
    let people = database
        .sync_config_people(config.people.config_people(&config.permissions.owner))
        .await?;
    if people.created > 0 || people.linked > 0 || people.removed > 0 || people.conflicts > 0 {
        info!(
            created = people.created,
            linked = people.linked,
            removed = people.removed,
            conflicts = people.conflicts,
            "reconciled the persons from [people]"
        );
    }

    // A `[people]` link is a declaration about an account, so private chats
    // that were routed under their own name before it must move now, not on
    // their next message: a live Conversation refuses a different scope. This
    // is the same re-derive pass the WebUI runs after a manual claim.
    let accounts: Vec<weftic::event::ActorRef> = config
        .people
        .entries()
        .flat_map(|(_, _, accounts)| accounts.iter().cloned())
        .map(weftic::event::ActorRef::new)
        .collect();
    match database.resync_chats_of(&accounts).await {
        Ok(merged) if merged.chats > 0 => info!(
            chats = merged.chats,
            events = merged.events,
            "moved configured people's private chats into their scopes"
        ),
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(%error, "could not reconcile the scopes of configured people")
        }
    }

    // Stickers are filed in the background by their own small call, so no turn
    // pays for reading a picture nobody asked about. `off` keeps the labels a
    // platform already gave us and nothing else.
    let tagger_model =
        if config.stickers.enabled {
            match config.stickers.tag_model.as_str() {
                "off" => None,
                "main" => Some(model.clone()),
                spec => Some(Arc::new(config.model_register.resolve_spec(spec, &probe)?)
                    as Arc<dyn ChatModel>),
            }
        } else {
            None
        };
    if let Some(tagger_model) = tagger_model {
        let tagger = weftic::stickers::tag::StickerTagger::new(
            database.clone(),
            media.clone(),
            tagger_model,
            config.stickers.clone(),
        );
        info!(target: "stickers", "tagging with `{}`", tagger.model_id());
        tokio::spawn(tagger.run());
    }

    // A sticker carries the name of its set, so the first sticker of a set the
    // gateway ever sees puts that set in the import queue. The importer needs
    // the Telegram API and nothing else from the channel layer, so it builds its
    // own client instead of reaching into the running registry.
    if config.stickers.enabled
        && config.is_channel_enabled("telegram")
        && let Some(token) = config.channel_token("telegram")?
    {
        let client = Arc::new(weftic::channel::telegram::client::TelegramClient::new(
            token,
        ));
        let source = weftic::channel::telegram::stickers::TelegramStickerSource::new(client);
        let importer = weftic::stickers::import::StickerImporter::new(
            database.clone(),
            media.clone(),
            source,
            config.stickers.clone(),
        );
        tokio::spawn(importer.run());
    }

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
        // Ask once at boot so the very first turn already knows whether the
        // painter answers, then keep asking in the background: ComfyUI is
        // started and stopped by hand, and a tool that would only fail is left
        // out of the catalog instead.
        let prober = weftic::draw::health::Prober::new(&config.draw.base_url)?;
        let health = Arc::new(weftic::draw::health::DrawHealth::new(prober.check().await));
        let reachable = health.is_up();
        tokio::spawn({
            let health = health.clone();
            async move { weftic::draw::health::watch(prober, health).await }
        });
        info!(
            "drawing: {} workflow(s) from {}, comfy at {} ({})",
            registry.styles().len(),
            config.draw.workflows.display(),
            config.draw.base_url,
            if reachable {
                "answering"
            } else {
                "not answering; the draw tools stay out of the catalog until it does"
            }
        );
        Some((handle, registry, client, health))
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
    tool_router.register(ReportTool::for_tickets(database.clone()))?;
    tool_router.register(TicketCronTool::new(database.clone(), config.clock))?;
    if config.web.enabled {
        let web = Arc::new(WebClient::new(&config.web)?);
        if config.web.search {
            tool_router.register(WebSearchTool::new(web.clone()))?;
        }
        if config.web.fetch {
            tool_router.register(WebFetchTool::new(web))?;
        }
    }
    if let Some((handle, registry, client, _)) = &drawing {
        tool_router.register(DrawImageTool::new(
            handle.clone(),
            registry.clone(),
            config.draw.clone(),
        ))?;
        tool_router.register(EditImageTool::new(
            handle.clone(),
            registry.clone(),
            config.draw.clone(),
            client.clone(),
        ))?;
        tool_router.register(ImageJobTool::new(handle.clone()))?;
    }
    // The probe is registered even with [draw] closed: the tool then says the
    // capability is disabled, which is different from a painter that stopped.
    let draw_probe = drawing
        .as_ref()
        .map(|(_, _, _, health)| (health.clone(), config.draw.base_url.clone()));
    tool_router.register(ServiceStatusTool::new(draw_probe))?;
    if !skills.is_empty() {
        tool_router.register(SkillTool::new(skills.clone()))?;
    }

    let channel_templates = config.channel_templates()?;

    let mut template_names: Vec<String> = channel_templates
        .values()
        .flat_map(|templates| templates.names().map(str::to_string))
        .collect();
    template_names.push(config.ticket.worker_template.clone());
    // The Ticket Router is a separate decision session with one history per scope.
    template_names.push("ticket_router".to_string());

    let system_prompt_manager =
        SystemPromptManager::new(&config.system_prompt, template_names)?.with_skills(&skills);

    let files = model.files_client();
    let mut engine = AgentEngine::new(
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
    .with_database(database.clone());
    if let Some((_, _, _, health)) = &drawing {
        engine = engine.with_draw(health.clone());
    }
    // A provider with a file store can take a picture by id: upload once, then
    // name it, instead of paying its base64 payload in every request.
    if let Some(files) = files {
        engine = engine.with_media_uploader(Arc::new(weftic::media::FilesUploader::new(
            files,
            database.clone(),
        )));
    }
    let engine = Arc::new(engine);
    engine.init()?;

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

    // One summarizer for every scope's hot Threads. It only writes bounded
    // summaries; the messages stay the source of truth.
    if config.ticket.thread_memory.enabled {
        let service = ThreadMemoryService::new(
            database.clone(),
            engine.model(),
            config.ticket.thread_memory.clone(),
        );
        tokio::spawn(service.run());
        info!(
            "thread memory: summarizing every {}s (hot {}, after {} messages or {}s idle)",
            config.ticket.thread_memory.tick_secs,
            config.ticket.thread_memory.hot_threads,
            config.ticket.thread_memory.summarize_after_messages,
            config.ticket.thread_memory.idle_secs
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

    // The Ticket runtime is the only runtime; there is no legacy pair to start.
    let outbound = Arc::new(weftic::ticket::ChannelRouterOutbound::new(
        registry.clone(),
        database.clone(),
        media.clone(),
    ));
    let maker = Arc::new(
        weftic::ticket::AgentDecisionMaker::new(
            engine.clone(),
            config.workspace.base.clone(),
            database.clone(),
        )
        .with_router_history(config.ticket.router.policy()),
    );
    let router = Arc::new(
        weftic::ticket::TicketRouterService::new(
            database.clone(),
            outbound,
            maker,
            config.ticket.batch_limit,
            std::time::Duration::from_secs(config.ticket.router_interval_secs),
        )
        .with_hot_threads(if config.ticket.thread_memory.enabled {
            config.ticket.thread_memory.hot_threads
        } else {
            0
        }),
    );
    tokio::spawn(router.run());

    if config.ticket.burst.enabled {
        let bursts = Arc::new(weftic::ticket::BurstService::new(
            database.clone(),
            config.ticket.burst.settings(),
            config.ticket.burst.tick_ms,
            config.ticket.burst.batch_limit,
        ));
        tokio::spawn(bursts.run());
        info!(
            "ticket: bursts every {}ms (text settle {}ms, media settle {}ms)",
            config.ticket.burst.tick_ms,
            config.ticket.burst.text_settle_ms,
            config.ticket.burst.media_settle_ms
        );
    } else {
        info!("ticket: burst grouping is disabled by [ticket.burst].enabled");
    }

    let runner = Arc::new(weftic::ticket::AgentWorkerRunner::new(
        database.clone(),
        engine.clone(),
        config.workspace.base.clone(),
        config.ticket.worker_template.clone(),
    ));
    let workers = Arc::new(
        weftic::ticket::TicketWorkerService::new(
            database.clone(),
            runner,
            config.ticket.batch_limit,
            std::time::Duration::from_secs(config.ticket.worker_interval_secs),
        )
        .with_turn_timeout(config.ticket.worker_turn_timeout()),
    );
    tokio::spawn(workers.run());
    info!(
        "ticket: router every {}s, workers every {}s",
        config.ticket.router_interval_secs, config.ticket.worker_interval_secs
    );

    if config.ticket.cron.enabled {
        let crons = Arc::new(weftic::ticket::TicketCronService::new(
            database.clone(),
            config.workspace.base.clone(),
            config.clock,
            weftic::ticket::CronSettings::from(&config.ticket.cron),
        ));
        tokio::spawn(crons.run());
        info!("ticket: cron every {}s", config.ticket.cron.tick_secs);
    } else {
        info!("ticket: cron is disabled by [ticket.cron].enabled");
    }

    let resolver = SessionResolver::with_access_store(
        config.workspace.base.clone(),
        channel_templates,
        registry.clone(),
        config.permissions.clone(),
        access,
    )
    .with_admin(config.admin.enabled);

    let mut manager = SessionManager::new(
        engine,
        resolver,
        "main",
        database.clone(),
        media,
        config.clock,
    );
    manager = manager
        .with_downloads(downloads.clone())
        .with_bot_names(config.ticket.bot_names.clone());
    if config.ticket.burst.enabled {
        manager = manager.with_burst(config.ticket.burst.settings());
    }
    manager = manager.with_ticket_mode(true);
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

#[cfg(test)]
mod tests {
    use super::log_filter;

    #[test]
    fn chatty_crates_are_pinned_to_warn() {
        let filter = log_filter("debug").to_string();
        for target in ["hyper_util", "reqwest", "tungstenite", "rustls"] {
            assert!(
                filter.contains(&format!("{target}=warn")),
                "expected {target}=warn in {filter}"
            );
        }
    }

    #[test]
    fn a_named_chatty_crate_keeps_the_operators_level() {
        let filter = log_filter("debug,hyper_util=trace").to_string();
        assert!(
            !filter.contains("hyper_util=warn"),
            "a named crate must not be overridden: {filter}"
        );
        assert!(
            filter.contains("hyper_util=trace"),
            "expected hyper_util=trace in {filter}"
        );
    }

    #[test]
    fn an_unset_filter_still_logs_info() {
        let filter = log_filter("  ").to_string();
        assert!(filter.contains("info"), "expected info in {filter}");
    }
}
