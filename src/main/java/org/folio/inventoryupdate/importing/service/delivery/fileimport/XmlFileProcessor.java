package org.folio.inventoryupdate.importing.service.delivery.fileimport;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.util.UUID;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.inventoryupdate.importing.moduledata.Channel;
import org.folio.inventoryupdate.importing.moduledata.ImportJob;
import org.folio.inventoryupdate.importing.moduledata.database.EntityStorage;
import org.folio.inventoryupdate.importing.service.delivery.fileimport.reporting.Reporting;
import org.folio.inventoryupdate.importing.service.delivery.fileimport.transformation.XmlRecordsReader;
import org.folio.inventoryupdate.importing.service.delivery.fileimport.transformation.XmlTransformationPipeline;

/**
 * File processing is made up of following components, listed in the order of processing.
 * <li>a queue of source files (in VertX file system, synchronous access)</li>
 * <li>a file listener (a verticle) that feeds files from the queue to the processor</li>
 * <li>a SAX parser splitting a file of records into individual XML records (synchronous)</li>
 * <li>an XSLT transformation pipeline and an XML to JSON converter, handling individual xml records (synchronous)</li>
 * <li>a client that collects records into sets of 100 JSON objects and pushes the result to Inventory Update, one
 * batch at a time (asynchronous)</li>
 * <p/>The import process additionally uses a logging component for reporting status and errors.
 */
public class XmlFileProcessor extends FileProcessor {

  public static final Logger logger = LogManager.getLogger("ImportJob");
  XmlTransformationPipeline transformationPipeline;
  InventoryBatchUpdater inventoryBatchUpdater;
  final Vertx vertx;

  public XmlFileProcessor(Vertx vertx, String tenant, UUID channelId) {
    super();
    this.vertx = vertx;
    this.channelId = channelId;
    this.configStorage = new EntityStorage(vertx, tenant);
    this.tenant = tenant;
  }

  /**
   * Creates processing pipeline. With
   * <li>XML transformation</li><li>XML-to-JSON conversion</li><li>batch upserting to inventory storage</li>
   * <li>reporting for a new or restored job</li>
   *
   * @param inventoryBatchUpdater component responsible for batch and putting transformed records to inventory
   * @param pausedJob persisted job to restore from previous verticle deployment, or null to create a new job
   * @return file processor with pipeline
   */
  public Future<XmlFileProcessor> withProcessingPipeline(InventoryBatchUpdater inventoryBatchUpdater,
                                                         ImportJob pausedJob) {
    Future<ImportJob> job = pausedJob == null
        ? new Channel().withTenant(tenant).getById(channelId, configStorage)
            .map(channel -> new ImportJob().initiate((Channel) channel.withCreatingUser(null)))
        : Future.succeededFuture(pausedJob);
    return job.compose(currentJob -> XmlTransformationPipeline
        .create(vertx, tenant, currentJob.getRecord().transformation())
        .compose(pipelineCreated -> {
          this.importJob = currentJob;
          inventoryBatchUpdater.forFileProcessor(this);
          this.transformationPipeline = pipelineCreated.withTarget(inventoryBatchUpdater);
          this.inventoryBatchUpdater = inventoryBatchUpdater;
          this.reporting = new Reporting(this, tenant, vertx);
          if (pausedJob == null) {
            return configStorage.storeEntity(importJob).map(this);
          }
          paused = true;
          Integer amountImported = pausedJob.getRecord().amountImported();
          if (amountImported != null) {
            reporting.incrementRecordsProcessed(amountImported);
          }
          return Future.succeededFuture(this);
        }));
  }

  @Override
  public XmlFileProcessor forFileListener(FileListener fileListener) {
    this.fileListener = fileListener;
    return this;
  }

  /**
   * Reads XML file and splits it into individual records that are forwarded to the transformation pipeline.
   *
   * @param xmlFile an XML file containing a `collection` of 0 or more `record`s
   * @return future completion of the file import
   */
  public Future<Void> processFile(SourceFile xmlFile) {
    return reporting.nowProcessing(xmlFile.getName(), channelId)
        .onFailure(f -> halt("Internal error initialising processing of "
            + xmlFile.getName() + ":" + f.getMessage()))
        .compose(v -> {
          Future<Void> fileFinished = inventoryBatchUpdater.startFile();
          try {
            return vertx.executeBlocking(new XmlRecordsReader(xmlFile, transformationPipeline), true)
                .compose(ignored -> fileFinished)
                .recover(cause -> {
                  logger.error("Processing failed with {}", cause.getMessage());
                  halt("Processing of " + xmlFile.getName() + " failed with " + cause.getMessage());
                  inventoryBatchUpdater.failCurrentFile(cause);
                  return Future.succeededFuture();
                });
          } catch (Exception e) {
            return Future.failedFuture("Could not open XML source file for importing " + e.getMessage());
          }
        }).compose(ignored -> pausePersisted(),
            failure -> pausePersisted().compose(ignored -> Future.failedFuture(failure)));
  }

  public String getStats() {
    String stats = "Transformation, records processed: " + transformationPipeline.getRecordsProcessed()
        + ", Upserting, records processed: " + inventoryBatchUpdater.getRecordsProcessed()
        + ".";
    if (transformationPipeline.getRecordsProcessed() > 0 && inventoryBatchUpdater.getRecordsProcessed() > 0) {
      stats += " Transformation: "
          + (transformationPipeline.getProcessingTime() > 0
          ? (transformationPipeline.getRecordsProcessed() * 1000000000L / transformationPipeline.getProcessingTime())
          : " - ")
          + " recs/s."
          + " Upserting: "
          + (inventoryBatchUpdater.getProcessingTime() > 0
          ? (inventoryBatchUpdater.getRecordsProcessed() * 1000000000L / inventoryBatchUpdater.getProcessingTime())
          : " - ")
          + " recs/s.";
    }
    return stats;
  }
}
