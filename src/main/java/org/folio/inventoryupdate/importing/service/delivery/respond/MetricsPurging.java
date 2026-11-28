package org.folio.inventoryupdate.importing.service.delivery.respond;

import io.vertx.core.Future;
import io.vertx.sqlclient.Tuple;
import java.time.LocalDateTime;
import java.time.Period;
import java.time.temporal.ChronoUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.inventoryupdate.importing.foliodata.SettingsClient;
import org.folio.inventoryupdate.importing.service.ServiceRequest;
import org.folio.inventoryupdate.importing.utils.Miscellaneous;
import org.folio.inventoryupdate.importing.utils.SettableClock;
import org.folio.tlib.postgres.TenantPgPool;

public class MetricsPurging {

  private static final Logger logger = LogManager.getLogger(MetricsPurging.class);

  public static Future<Void> purgeAgedMetrics(ServiceRequest request) {
    logger.info("Running process: purge aged metrics");
    return SettingsClient.getStringValue(request.routingContext(), "mod-inventory-update", "PURGE_METRICS_AFTER")
        .map(MetricsPurging::getCutOffDate)
        .compose(cutOff -> purgeProcessedFilesByAge(request.entityStorage().getTenantPool(), cutOff))
        .compose(ignored -> request.routingContext().response().setStatusCode(204).end());
  }

  private static LocalDateTime getCutOffDate(String purgeSetting) {
    Period ageForDeletion = Miscellaneous.getPeriod(purgeSetting, 3, "MONTHS");
    return SettableClock.getLocalDateTime().minus(ageForDeletion).truncatedTo(ChronoUnit.MINUTES);
  }

  private static Future<Void> purgeProcessedFilesByAge(TenantPgPool pool, LocalDateTime cutOff) {
    return pool.preparedQuery("DELETE FROM " + pool.getSchema() + ".processed_file WHERE started < $1")
        .execute(Tuple.of(cutOff))
        .onSuccess(result -> logger.info("{} import metrics deleted", result.rowCount()))
        .onFailure(error -> logger.error("Error deleting aged metrics", error))
        .mapEmpty();
  }
}
