package org.folio.inventoryupdate.importing.service.delivery.fileimport;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.ThreadingModel;
import io.vertx.core.VerticleBase;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.RoutingContext;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.inventoryupdate.importing.moduledata.Channel;
import org.folio.okapi.common.logging.FolioLocal;
import org.folio.okapi.common.logging.FolioLoggingContext;

public abstract class FileListener extends VerticleBase {

  public static final Logger logger = LogManager.getLogger(FileListener.class);

  protected String tenant;
  protected Channel channel;
  protected RoutingContext routingContext;
  protected FileQueue fileQueue;
  protected Vertx deploymentVertx;
  protected String deploymentId;

  // For demarcating jobs by start/end
  protected AtomicBoolean fileQueuePassive = new AtomicBoolean(true);

  private final AtomicReference<FileProcessor> fileProcessor = new AtomicReference<>();

  public FileProcessor getProcessor() {
    return fileProcessor.get();
  }

  protected void setProcessor(FileProcessor processor) {
    fileProcessor.set(processor);
  }

  public void updateChannel(Channel channel) {
    this.channel = channel;
  }

  public UUID getConfigId() {
    return channel.getId();
  }

  public void markFileQueuePassive() {
    fileQueuePassive.set(true);
  }

  public boolean fileQueueIsPassive() {
    return fileQueuePassive.get();
  }

  public Future<Boolean> queueIsEmpty() {
    return fileQueue.isEmpty();
  }

  public abstract void listen();

  /**
   * Gets existing file processor or instantiates a new one.
   *
   * @param activating true if new job must be initialized, false to continue with existing processor.
   * @return new or previously initialized file processor
   */
  public abstract Future<FileProcessor> getFileProcessor(boolean activating);

  /**
   * Get next file from queue unless there is already a file in the processing slot.<br/>
   * Exception: Normally, a file in the processing slot will be a currently processing file that should be
   * waited for to finish. However, if this is an activation of a new job or is a resumption of a paused job,
   * then it is assumed that this file is from a past, interrupted run and that it should be re-processed.
   *
   * @return next file from filesystem queue
   *   <li>except, if there is already a file currently processing: returns null</li>
   *   <li>except, if the process is being newly activated or resumed, then returns the currently promoted file after
   *   all, to restart processing with that</li>
   *   <li>except, if there is no promoted file and no files in queue: returns null.</li>
   */
  public Future<SourceFile> getNextFileIfPossible(boolean fileQueuePassive, boolean processorResuming) {
    return fileQueue.hasFileInProcess()
        .compose(inProcess -> {
          if (inProcess && (fileQueuePassive || processorResuming)) {
            return fileQueue.currentlyPromotedFile();
          } else {
            return fileQueue.promoteAndGetNextFileIfPossible();
          }
        });
  }

  public boolean importJobPaused() {
    FileProcessor processor = getProcessor();
    return processor != null && processor.paused();
  }

  public Future<Void> undeploy() {
    return deploymentVertx.undeploy(deploymentId);
  }

  public Future<String> deploy() {
    // Use new Vertx so that we can close it -- if the channel is removed again -- without closing the Okapi client
    // for all other requests (it's the underlying Vert.X WebClient that we avoid closing, to be accurate).
    // Creating a new Vertx will give us a warning in the logs.
    var deploymentOptions = new DeploymentOptions()
        .setConfig(makeConfig())
        .setWorkerPoolSize(4)
        .setInstances(1)
        .setThreadingModel(ThreadingModel.WORKER)
        .setMaxWorkerExecuteTime(10)
        .setMaxWorkerExecuteTimeUnit(TimeUnit.MINUTES);
    deploymentVertx = Vertx.vertx();
    return deploymentVertx.deployVerticle(this, deploymentOptions)
        .map(id -> {
          deploymentId = id;
          var msg = "Started verticle [%s] on Vertx %s for [%s] and channel [%s]."
              .formatted(deploymentId, deploymentVertx, tenant, channel.getRecord().name());
          logger.info("{}", msg);
          return msg;
        })
        .recover(e -> {
          logger.error("Couldn't start file processor verticle for tenant [{}] and channel ID [{}].",
              tenant, channel.getId(), e);
          return Future.failedFuture("Couldn't launch file processor for channel ["
              + channel.getRecord().name() + "].");
        });
  }

  public void logCtx() {
    FolioLoggingContext.put(FolioLocal.TENANT_ID, config().getString("tenantId"));
    FolioLoggingContext.put(FolioLocal.REQUEST_ID, config().getString("requestId"));
    FolioLoggingContext.put(FolioLocal.MODULE_ID, config().getString("moduleId"));
    FolioLoggingContext.put(FolioLocal.USER_ID, config().getString("userId"));
  }

  private JsonObject makeConfig() {
    JsonObject cfg = new JsonObject();
    cfg.put("tenantId", new FolioLoggingContext().lookup("tenantId"));
    cfg.put("requestId", new FolioLoggingContext().lookup("requestId"));
    cfg.put("moduleId", new FolioLoggingContext().lookup("moduleId"));
    cfg.put("userId", new FolioLoggingContext().lookup("userId"));
    return cfg;
  }
}
