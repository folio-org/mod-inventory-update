package org.folio.inventoryupdate.importing.service.delivery.fileimport;

import io.vertx.core.Future;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.folio.inventoryupdate.importing.moduledata.ImportJob;
import org.folio.inventoryupdate.importing.moduledata.database.EntityStorage;
import org.folio.inventoryupdate.importing.service.delivery.fileimport.reporting.Reporting;
import org.folio.inventoryupdate.importing.utils.SettableClock;

public abstract class FileProcessor {
  UUID channelId;
  ImportJob importJob;
  Reporting reporting;
  FileListener fileListener;
  volatile boolean paused;
  AtomicBoolean running = new AtomicBoolean(false);
  AtomicBoolean resuming = new AtomicBoolean(false);
  EntityStorage configStorage;
  String tenant;
  private Future<Void> pauseWrite = Future.succeededFuture();

  public FileProcessor running() {
    running.set(true);
    return this;
  }

  /**
   * Sets the file processor that the file listener forwards files to.
   */
  public FileProcessor forFileListener(FileListener fileListener) {
    this.fileListener = fileListener;
    this.fileListener.logCtx();
    return this;
  }

  public void logCtx() {
    fileListener.logCtx();
  }

  public abstract Future<Void> processFile(SourceFile file);

  public boolean paused() {
    return paused;
  }

  public boolean isResuming() {
    return resuming.get();
  }

  public void setResuming(boolean resuming) {
    this.resuming.set(resuming);
  }

  // Ensure that an operator and a fatal error do not both mark the job paused at the same time.
  public synchronized Future<Void> pause() {
    if (paused) {
      return pauseWrite;
    }
    paused = true;
    pauseWrite = importJob.logStatus(ImportJob.JobStatus.PAUSED,
        "On operator's request", reporting.getRecordsProcessed(), configStorage);
    reporting.log("Job paused");
    reporting.reportFileStats();
    return pauseWrite;
  }

  public Future<Boolean> resume(boolean discardFileInProcess) {
    return pausePersisted()
        .compose(v -> fileListener.fileQueue.currentlyPromotedFile())
        .compose(file -> {
          if (discardFileInProcess && file != null) {
            return file.discard().compose(v -> resumeWithRemainingFiles(true, false));
          }
          return resumeWithRemainingFiles(false, file != null);
        });
  }

  private Future<Boolean> resumeWithRemainingFiles(boolean fileDiscarded, boolean promotedFileRetained) {
    return fileListener.fileQueue.isEmpty()
        .compose(noMoreFiles -> {
          if (fileDiscarded && noMoreFiles) {
            return importJob
                .logStatus(ImportJob.JobStatus.DONE, "", reporting.getRecordsProcessed(), configStorage)
                .compose(v -> logFinish(reporting.getRecordsProcessed()))
                .onSuccess(v -> fileListener.markFileQueuePassive())
                .map(true);
          }
          if (noMoreFiles && !promotedFileRetained) {
            return Future.succeededFuture(false);
          }
          return importJob
              .logStatus(ImportJob.JobStatus.RUNNING, "", reporting.getRecordsProcessed(), configStorage)
              .map(true);
        })
        .onSuccess(resumed -> {
          if (resumed) {
            setResuming(promotedFileRetained);
            paused = false;
          }
        });
  }

  public ImportJob getImportJob() {
    return importJob;
  }

  public UUID getImportConfigId() {
    return channelId;
  }

  public synchronized void halt(String errorMessage) {
    if (paused) {
      return;
    }
    paused = true;
    pauseWrite = importJob.logStatus(
        ImportJob.JobStatus.PAUSED, errorMessage, reporting.getRecordsProcessed(), configStorage);
    reporting.log(errorMessage);
    reporting.incrementFilesProcessed();
    reporting.reportFileStats();
    reporting.reportFileQueueStats(false);
  }

  synchronized Future<Void> pausePersisted() {
    return pauseWrite;
  }

  public Future<Boolean> fileQueueDone(boolean atEndOfCurrentFile) {
    return fileListener.queueIsEmpty()
        .compose(empty -> {
          if (empty && atEndOfCurrentFile && !reporting.pendingFileStats()) {
            fileListener.markFileQueuePassive();
          }
          return Future.succeededFuture(fileListener.fileQueueIsPassive());
        });
  }

  public Future<Void> logFinish(int recordCount) {
    return importJob.logFinish(SettableClock.getLocalDateTime(), recordCount, configStorage);
  }

  public abstract String getStats();
}
