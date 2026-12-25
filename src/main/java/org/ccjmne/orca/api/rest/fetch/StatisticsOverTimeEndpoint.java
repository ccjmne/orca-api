package org.ccjmne.orca.api.rest.fetch;

import static org.ccjmne.orca.jooq.codegen.Tables.CERTIFICATES;
import static org.ccjmne.orca.jooq.codegen.Tables.EMPLOYEES;
import static org.ccjmne.orca.jooq.codegen.Tables.SITES;
import static org.ccjmne.orca.jooq.codegen.Tables.SITES_EMPLOYEES;
import static org.ccjmne.orca.jooq.codegen.Tables.TRAININGS_EMPLOYEES;
import static org.ccjmne.orca.jooq.codegen.Tables.TRAININGTYPES_CERTIFICATES;

import java.time.LocalDate;

import javax.inject.Inject;
import javax.ws.rs.GET;
import javax.ws.rs.Path;

import org.ccjmne.orca.api.inject.business.QueryParams;
import org.ccjmne.orca.api.inject.core.ResourcesSelection;
import org.ccjmne.orca.api.inject.core.StatisticsSelection;
import org.ccjmne.orca.api.utils.Fields;
import org.ccjmne.orca.api.utils.JSONFields;
import org.eclipse.jdt.annotation.NonNull;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.JoinType;
import org.jooq.JSONB;
import org.jooq.Record;
import org.jooq.Record1;
import org.jooq.Result;
import org.jooq.SelectQuery;
import org.jooq.Table;
import org.jooq.impl.DSL;

import com.google.common.base.MoreObjects;

/**
 * Compute statistics for core resources at multiple points in time.
 *
 * @author ccjmne
 */
@Path("statistics-over-time")
public class StatisticsOverTimeEndpoint {

  private static final String DATE_SERIES_FIELD_NAME = "date";
  private static final JSONB  EMPTY_SITE_STATS       = JSONB.valueOf(
      "{\"status\":\"ok\",\"valid\":0,\"invalid\":0,\"percent\":0,\"target\":0,\"of\":0,\"missing\":0,\"lasting\":0,\"expiring\":0,\"expired\":0,\"voided\":0}");

  private final DSLContext          ctx;
  private final QueryParams         parameters;
  private final ResourcesSelection  resourcesSelection;
  private final StatisticsSelection statisticsSelection;

  private final Field<@NonNull LocalDate> date;

  @Inject
  private StatisticsOverTimeEndpoint(final DSLContext ctx, final QueryParams parameters, final ResourcesSelection resourcesSelection) {
    this.ctx = ctx;
    this.parameters = parameters;
    this.resourcesSelection = resourcesSelection;
    this.statisticsSelection = new StatisticsSelection(DSL.field(DATE_SERIES_FIELD_NAME, LocalDate.class));
    this.date = DSL
        .field("generate_series({0}, {1}, {2})::date", LocalDate.class,
               parameters.get(QueryParams.FROM_OR_TODAY),
               parameters.get(QueryParams.TO_OR_TODAY),
               parameters.get(QueryParams.INTERVAL))
        .as(DATE_SERIES_FIELD_NAME);
  }

  @GET
  @Path("employees/{employee}")
  public Result<? extends Record> getEmployeeStatsOverTime() {
    final Table<Record> employees = this.resourcesSelection.scopeEmployees().asTable();
    final Table<? extends Record> stats = this.statisticsSelection.selectEmployeesStats().asTable();
    return this.ctx.fetch(this.seriesify(DSL.select().from(employees).leftOuterJoin(stats)
        .on(stats.field(TRAININGS_EMPLOYEES.TREM_EMPL_FK).eq(employees.field(EMPLOYEES.EMPL_PK))).asTable(), Fields.EMPLOYEES_STATS_FIELDS));
  }

  @GET
  @Path("sites/{site}")
  public Result<? extends Record> getSiteStatsOverTime() {
    final Table<Record> sites = this.resourcesSelection.scopeSites().asTable();
    final Table<? extends Record> stats = this.statisticsSelection.selectSitesStats().asTable();
    final Table<? extends Record> siteStats = DSL.select().from(sites).leftOuterJoin(stats)
        .on(stats.field(SITES_EMPLOYEES.SIEM_SITE_FK).eq(sites.field(SITES.SITE_PK))).asTable();
    final Field<JSONB> emptyStats = DSL.select(JSONFields.objectAgg(CERTIFICATES.CERT_PK, DSL.val(EMPTY_SITE_STATS)))
        .from(sites).crossJoin(CERTIFICATES).asField();
    return this.ctx.fetch(this.seriesify(siteStats, Fields.SITES_STATS_FIELDS, emptyStats));
  }

  @GET
  @Path("sites-groups/*")
  public Result<? extends Record> getSitesGroupStatsOverTime() {
    if (!this.parameters.isDefault(QueryParams.GROUP_BY)) {
      throw new IllegalArgumentException("Statistics history generation may not be used with the 'group-by' parameter.");
    }
    
    return this.getSpecificSitesGroupStatsOverTime();
  }

  @GET
  @Path("sites-groups/{group-by}/{group-value}")
  public Result<? extends Record> getSpecificSitesGroupStatsOverTime() {
    final Table<? extends Record> sites = this.resourcesSelection.selectSites().asTable();
    try (final SelectQuery<? extends Record> stats = this.statisticsSelection.selectSitesGroupsStats()) {
      stats.addJoin(sites, JoinType.RIGHT_OUTER_JOIN, sites.field(SITES.SITE_PK).eq(Fields.unqualify(SITES_EMPLOYEES.SIEM_SITE_FK)));
      return this.ctx.fetch(this.seriesify(stats.asTable(), Fields.SITES_GROUPS_STATS_FIELDS));
    }
  }

  private SelectQuery<? extends Record> seriesify(final Table<? extends Record> stats, final String[] fields) {
    return this.seriesify(stats, fields, DSL.val(JSONB.valueOf("{}")));
  }

  private SelectQuery<? extends Record> seriesify(final Table<? extends Record> stats, final String[] fields, final Field<JSONB> fallback) {
    final Table<Record1<@NonNull LocalDate>> dates = DSL.select(this.date)
        .union(DSL.select(this.parameters.get(QueryParams.TO_OR_TODAY)))
        .asTable();
    final Field<JSONB> aggregation = JSONFields
        .objectAgg(MoreObjects.firstNonNull(stats.field(CERTIFICATES.CERT_PK), stats.field(TRAININGTYPES_CERTIFICATES.TTCE_CERT_FK)), stats.fields(fields));
    return DSL
        .select(dates.field(this.date))
        .select(DSL.coalesce(DSL.<JSONB>nullif(aggregation, DSL.val(JSONB.valueOf("{}"))), fallback).as("stats"))
        .from(dates)
        .leftOuterJoin(DSL.lateral(stats)).on(DSL.noCondition())
        .groupBy(this.date)
        .orderBy(this.date)
        .getQuery();
  }
}
