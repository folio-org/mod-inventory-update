package org.folio.inventoryupdate.importing.service.delivery.fileimport;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import java.util.concurrent.atomic.AtomicBoolean;
import org.folio.inventoryupdate.importing.moduledata.Channel;
import org.folio.inventoryupdate.importing.moduledata.ImportJob;
import org.folio.inventoryupdate.importing.moduledata.database.EntityStorage;
import org.folio.inventoryupdate.importing.service.ImportService;
import org.folio.inventoryupdate.importing.service.ServiceRequest;

/**
 * Listens for incoming source files in a file queue and forwards them to a file processor for splitting,
 * transformation, and ingestion.
 * <p/>Will instantiate a new job (with job ID, start timestamp etc.) if there was no active job already when the
 * file was picked up. Conversely, if an import job was already in progress, the file is considered yet another
 * part of that job.
 */
public class XmlFileListener extends FileListener {

  public XmlFileListener(ServiceRequest request, Channel channel) {
    this.tenant = request.tenant();
    this.channel = channel;
    this.routingContext = request.routingContext();
    this.fileQueue = ImportService.getFileQueue(request, getConfigId());
  }

  @Override
  public Future<?> start() throws Exception {
    logCtx();
    logger.info("Starting verticle with deployment ID {}, listening for files "
            + "for channel {} [{}], tenant [{}}].",
        this::deploymentID, () -> channel.getName(), () -> channel.getId(), () -> tenant);

    /*
     Start source file listener for the channel.
     If the channel's latest job has status 'PAUSED', then restore the paused job. The listener will wait for
     `resume-job` before processing files under that job.
     Otherwise, the listening channel will create a new job when it picks up a file from the queue.
    */
    return new ImportJob().findLatestJobIfPaused(new EntityStorage(vertx, tenant), getConfigId())
        .compose(pausedJob -> pausedJob == null
            ? Future.succeededFuture()
            : initializeProcessor(pausedJob).mapEmpty())
        .compose(ignored -> {
          Promise<Void> listening = Promise.promise();
          // The polling timer must be owned by this verticle so undeploy cancels it.
          context.runOnContext(event -> {
            listen();
            listening.complete();
          });
          return listening.future();
        });
  }

  public boolean isListening() {
    return channel.getRecord().listening();
  }

  @Override
  public void listen() {
    AtomicBoolean clear = new AtomicBoolean(true);
    vertx.setPeriodic(200, r -> {
      if (isListening() && !importJobPaused() && clear.get()) {
        clear.set(false);
        FileProcessor currentProcessor = fileProcessor;
        boolean processorResuming = currentProcessor != null && currentProcessor.isResuming();
        getNextFileIfPossible(fileQueuePassive.get(), processorResuming)
            .onFailure(f -> logger.error("Error when maybe fetching next file {}", f.getMessage()))
            .compose(currentFile -> {
              if (currentFile != null) {  // null if queue is either empty or already has a file in progress
                return getFileProcessor(fileQueuePassive.get())
                    .compose(processor -> {
                      processor.setResuming(false);
                      return processor.processFile(currentFile);
                    })
                    .compose(na -> {
                      if (!importJobPaused()) { // if paused mid-file, keep file to resume
                        return currentFile.discard().mapEmpty();
                      } else {
                        return Future.succeededFuture(null);
                      }
                    })
                    .onFailure(f -> logger.error("Error processing file: {}", f.getMessage()));
              } else {
                return Future.succeededFuture(null);
              }
            }).andThen(na -> clear.set(true));
      }
    });
  }

  public Future<FileProcessor> getFileProcessor(boolean instantiate) {
    return instantiate ? initializeProcessor(null) : Future.succeededFuture(fileProcessor);
  }

  private Future<FileProcessor> initializeProcessor(ImportJob pausedJob) {
    return new XmlFileProcessor(vertx, tenant, getConfigId())
        .forFileListener(this)
        .withProcessingPipeline(new InventoryBatchUpdater(routingContext), pausedJob)
        .map(processor -> {
          fileQueuePassive.set(false);
          FileProcessor runningProcessor = processor.running();
          this.fileProcessor = runningProcessor;
          return runningProcessor;
        });
  }
}
