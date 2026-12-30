package org.ccjmne.orca.api.inject.core;

import static org.ccjmne.orca.jooq.codegen.Tables.EMPLOYEES;
import static org.ccjmne.orca.jooq.codegen.Tables.SITES;
import static org.ccjmne.orca.jooq.codegen.Tables.SITES_EMPLOYEES;
import static org.ccjmne.orca.jooq.codegen.Tables.SITES_TAGS;
import static org.ccjmne.orca.jooq.codegen.Tables.TAGS;
import static org.ccjmne.orca.jooq.codegen.Tables.TRAININGS;
import static org.ccjmne.orca.jooq.codegen.Tables.TRAININGS_EMPLOYEES;
import static org.ccjmne.orca.jooq.codegen.Tables.TRAININGS_TRAINERS;

import java.sql.Date;
import java.util.Arrays;

import javax.inject.Inject;
import javax.ws.rs.ForbiddenException;

import org.ccjmne.orca.api.inject.business.QueryParams;
import org.ccjmne.orca.api.inject.business.RecordsCollator;
import org.ccjmne.orca.api.inject.business.Restrictions;
import org.ccjmne.orca.api.utils.Constants;
import org.ccjmne.orca.api.utils.Fields;
import org.ccjmne.orca.api.utils.JSONFields;
import org.jooq.Field;
import org.jooq.JoinType;
import org.jooq.Record;
import org.jooq.SelectQuery;
import org.jooq.Table;
import org.jooq.impl.DSL;

/**
 * Used to select resources whose access should be restricted.<br />
 * <strong>All access to these resources shall be done through this
 * class!</strong><br />
 *
 * @author ccjmne
 */
public class ResourcesSelection {

  private final QueryParams     parameters;
  private final Restrictions    restrictions;
  private final RecordsCollator recordsCollator;

  @Inject
  public ResourcesSelection(final QueryParams parameters, final Restrictions restrictions, final RecordsCollator recordsCollator) {
    this.parameters = parameters;
    this.restrictions = restrictions;
    this.recordsCollator = recordsCollator;
  }

  /**
   * "Retired" employees (i.e.: those that aren't assigned to any site as per
   * the most relevant update) should only ever be accessed through their
   * training sessions, since they only need to keep existing there for
   * history purposes.<br />
   * Thus, employees that aren't assigned to any site can be accessed if and
   * only if:
   * <ul>
   * <li>Fetching a specific employee ({@code has(QueryParameters.EMPLOYEE)}),
   * and:</li>
   * <li>{@link Restrictions#canAccessSessions()} is {@code true}</li>
   * </ul>
   * Or:
   * <ul>
   * <li>Fetching a specific training session
   * ({@code has(QueryParameters.SESSION)})</li>
   * </ul>
   */
  public boolean includeRetiredEmployees() {
    return this.parameters.has(QueryParams.SESSION) || ((this.parameters.has(QueryParams.EMPLOYEE)
        || this.parameters.isEnabled(QueryParams.TRAINERS_ONLY)) && this.restrictions.canAccessSessions());
  }

  /**
   * Scopes the {@code EMPLOYEE} table to the ones that are available to the user.
   *
   * @return A {@code Select}ion of all available employees
   */
  public SelectQuery<Record> scopeEmployees() {
    return this.scopeEmployeesImpl(this.scopeSites().asTable());
  }

  /**
   * Selects employees based on the user's {@code ACCESS} level, then filters and
   * sorts the resulting dataset leveraging {@link RecordsCollator}.
   *
   * @return A filtered and sorted {@code Select}ion of employees
   */
  public SelectQuery<Record> selectEmployees() {
    try (final SelectQuery<Record> query = this.scopeEmployeesImpl(this.selectSites().asTable())) {

      if (this.parameters.has(QueryParams.SESSION)) {
        query.addJoin(TRAININGS, TRAININGS.TRNG_PK.eq(TRAININGS_EMPLOYEES.TREM_TRNG_FK));
        query.addSelect(TRAININGS_EMPLOYEES.TREM_COMMENT,
                        Fields.effectiveTraineeOutcome(Fields.sessionPresenceOnly()).as(TRAININGS_EMPLOYEES.TREM_OUTCOME));
      }

      return this.recordsCollator.applyFiltering(query);
    }
  }

  /**
   * Scopes the {@code SITES} table to the ones that are available to the user.
   *
   * @return A {@code Select}ion of all available sites
   */
  public SelectQuery<Record> scopeSites() {
    final SelectQuery<Record> query = this.scopeSitesImpl();
    if (!this.parameters.isEnabled(QueryParams.INCLUDE_DECOMMISSIONED)) {
      query.addConditions(DSL.exists(DSL.selectFrom(SITES_EMPLOYEES)
          .where(SITES_EMPLOYEES.SIEM_SITE_FK.eq(SITES.SITE_PK))
          .and(SITES_EMPLOYEES.SIEM_UPDT_FK.eq(Fields.selectUpdate(this.parameters.get(QueryParams.DATE))))));
    }

    return query;
  }

  /**
   * Selects sites based on the user's {@code ACCESS} level, then filters and
   * sorts the resulting dataset leveraging {@link RecordsCollator}.
   *
   * @return A filtered and sorted {@code Select}ion of sites
   */
  public SelectQuery<Record> selectSites() {
    try (final SelectQuery<Record> query = this.scopeSitesImpl()) {
      query.addSelect(DSL.count(SITES_EMPLOYEES.SIEM_EMPL_FK).as("site_employees_count"));
      query.addSelect(DSL.count(SITES_EMPLOYEES.SIEM_EMPL_FK).filterWhere(EMPLOYEES.EMPL_PERMANENT.eq(Boolean.TRUE)).as("site_permanent_count"));
      query.addJoin(SITES_EMPLOYEES.join(EMPLOYEES).on(EMPLOYEES.EMPL_PK.eq(SITES_EMPLOYEES.SIEM_EMPL_FK)),
                    this.parameters.isEnabled(QueryParams.INCLUDE_DECOMMISSIONED) ? JoinType.LEFT_OUTER_JOIN : JoinType.JOIN,
                    SITES_EMPLOYEES.SIEM_SITE_FK.eq(SITES.SITE_PK)
                        .and(SITES_EMPLOYEES.SIEM_UPDT_FK.eq(Fields.selectUpdate(this.parameters.get(QueryParams.DATE)))));
      query.addGroupBy(SITES.fields());

      final Table<Record> sites = DSL
          .select(query.fields())
          .select(JSONFields.objectAgg(SITES_TAGS.SITA_TAGS_FK, Fields.TAG_VALUE_COERCED).as("site_tags"))
          .from(query)
          .leftOuterJoin(SITES_TAGS).on(SITES_TAGS.SITA_SITE_FK.eq(query.field(SITES.SITE_PK)))
          .leftOuterJoin(TAGS).on(TAGS.TAGS_PK.eq(SITES_TAGS.SITA_TAGS_FK)) // In order to extract TAGS_TYPE for TAG_VALUE_COERCED
          .groupBy(query.fields()).asTable();

      // This Condition uses the aggregated "site_tags" field
      return this.recordsCollator.applyFiltering(DSL.selectFrom(sites).where(this.parameters.get(QueryParams.GROUP_VALUE)));
    }
  }

  /**
   * Scopes the {@code SESSIONS} table to the ones that are available to the user.
   *
   * @return A {@code Select}ion of all available sessions
   */
  public SelectQuery<Record> scopeSessions() {
    if (!this.restrictions.canAccessSessions()) {
      throw new ForbiddenException();
    }

    try (final SelectQuery<Record> query = DSL.select().getQuery()) {
      query.addSelect(TRAININGS.fields());
      query.addFrom(TRAININGS);

      if (this.parameters.has(QueryParams.SESSION)) {
        query.addConditions(TRAININGS.TRNG_PK.eq(this.parameters.get(QueryParams.SESSION)));
      }

      if (this.parameters.has(QueryParams.EMPLOYEE)) {
        query.addSelect(Arrays.stream(TRAININGS_EMPLOYEES.fields())
            .map(field -> field.equals(TRAININGS_EMPLOYEES.TREM_OUTCOME)
                ? Fields.effectiveTraineeOutcome(Fields.sessionPresenceOnly()).as(field) : field)
            .toArray(Field<?>[]::new));
        query.addJoin(TRAININGS_EMPLOYEES, TRAININGS_EMPLOYEES.TREM_TRNG_FK.eq(TRAININGS.TRNG_PK)
            .and(TRAININGS_EMPLOYEES.TREM_EMPL_FK.eq(this.parameters.get(QueryParams.EMPLOYEE)))
            .and(TRAININGS_EMPLOYEES.TREM_EMPL_FK.ne(Constants.EMPLOYEE_ROOT)));
      }

      this.parameters.get(QueryParams.TRAINEES).forEach(t -> query.addConditions(DSL.exists(DSL.selectFrom(TRAININGS_EMPLOYEES)
          .where(TRAININGS_EMPLOYEES.TREM_TRNG_FK.eq(TRAININGS.TRNG_PK).and(TRAININGS_EMPLOYEES.TREM_EMPL_FK.eq(t))))));

      return query;
    }
  }

  /**
   * Selects sessions based on the user's {@code ACCESS} level, then filters and
   * sorts the resulting dataset leveraging {@link RecordsCollator}.
   *
   * @return A filtered and sorted {@code Select}ion of sessions
   */
  public SelectQuery<Record> selectSessions() {
    if (!this.restrictions.canAccessSessions()) {
      throw new ForbiddenException();
    }

    try (final SelectQuery<Record> query = this.scopeSessions()) {
      query.addSelect(Fields.sessionPresenceOnly().as("ttdf_presenceonly"));
      query.addSelect(JSONFields
          .arrayAgg(EMPLOYEES.fields(EMPLOYEES.EMPL_PK, EMPLOYEES.EMPL_EXTERNAL_ID, EMPLOYEES.EMPL_GENDER, EMPLOYEES.EMPL_FIRSTNAME, EMPLOYEES.EMPL_SURNAME))
          .as("trainers"));
      query.addJoin(TRAININGS_TRAINERS, JoinType.LEFT_OUTER_JOIN, TRAININGS_TRAINERS.TRTR_TRNG_FK.eq(TRAININGS.TRNG_PK));
      query.addJoin(EMPLOYEES, JoinType.LEFT_OUTER_JOIN, EMPLOYEES.EMPL_PK.eq(TRAININGS_TRAINERS.TRTR_EMPL_FK));
      query.addGroupBy(TRAININGS.fields());
      if (this.parameters.has(QueryParams.EMPLOYEE)) {
        query.addGroupBy(TRAININGS_EMPLOYEES.fields());
      }
      if (this.parameters.has(QueryParams.TRAINER)) {
        query.addConditions(DSL.exists(DSL.selectFrom(TRAININGS_TRAINERS).where(TRAININGS_TRAINERS.TRTR_TRNG_FK.eq(TRAININGS.TRNG_PK)
            .and(TRAININGS_TRAINERS.TRTR_EMPL_FK.eq(this.parameters.get(QueryParams.TRAINER))))));
      }

      if (!this.parameters.isDefault(QueryParams.FROM) || !this.parameters.isDefault(QueryParams.TO)) {
        // OVERLAPS works with half-open intervals, see
        // https://www.postgresql.org/docs/12/functions-datetime.html#FUNCTIONS-DATETIME-TABLE
        // We use [trng_start || trng_date, trng_date + '1 day') ∩ [from, to + '1 day')
        // to conceptually close the ranges.
        query.addConditions(DSL
            .row(
                 DSL.when(TRAININGS.TRNG_START.isNotNull(), TRAININGS.TRNG_START).otherwise(TRAININGS.TRNG_DATE),
                 TRAININGS.TRNG_DATE.plus(DSL.field("'1 day'::interval", Date.class)))
            .overlaps(
                      this.parameters.get(QueryParams.FROM),
                      this.parameters.get(QueryParams.TO).plus(DSL.field("'1 day'::interval", Date.class))));
      }

      return this.recordsCollator.applyFiltering(query);
    }
  }

  private SelectQuery<Record> scopeEmployeesImpl(final Table<Record> sites) {
    try (final SelectQuery<Record> query = DSL.select().getQuery()) {
      query.addSelect(EMPLOYEES.fields());
      query.addSelect(JSONFields.toJson(sites.fields(SITES.SITE_PK, SITES.SITE_EXTERNAL_ID, SITES.SITE_NAME)).as("site"));
      query.addFrom(EMPLOYEES);
      query.addConditions(EMPLOYEES.EMPL_PK.ne(Constants.EMPLOYEE_ROOT));
      query.addJoin(
                    SITES_EMPLOYEES,
                    SITES_EMPLOYEES.SIEM_EMPL_FK.eq(EMPLOYEES.EMPL_PK),
                    SITES_EMPLOYEES.SIEM_UPDT_FK.eq(Fields.selectUpdate(this.parameters.get(QueryParams.DATE))));
      query.addJoin(sites, this.includeRetiredEmployees() ? JoinType.LEFT_OUTER_JOIN : JoinType.JOIN,
                    sites.field(SITES.SITE_PK).eq(SITES_EMPLOYEES.SIEM_SITE_FK));

      if (this.parameters.has(QueryParams.EMPLOYEE)) {
        query.addConditions(EMPLOYEES.EMPL_PK.eq(this.parameters.get(QueryParams.EMPLOYEE)));
      }

      if (this.parameters.isEnabled(QueryParams.FILTER_BY_SESSIONS)) {
        if (!this.restrictions.canAccessSessions()) {
          throw new ForbiddenException();
        }

        query.addConditions(DSL.exists(DSL.selectFrom(TRAININGS_EMPLOYEES.join(TRAININGS).on(TRAININGS.TRNG_PK.eq(TRAININGS_EMPLOYEES.TREM_TRNG_FK)))
            .where(TRAININGS_EMPLOYEES.TREM_EMPL_FK.eq(EMPLOYEES.EMPL_PK))));
      }
      if (this.parameters.has(QueryParams.SESSION)) {
        if (!this.restrictions.canAccessSessions()) {
          throw new ForbiddenException();
        }

        query.addJoin(TRAININGS_EMPLOYEES, TRAININGS_EMPLOYEES.TREM_EMPL_FK.eq(EMPLOYEES.EMPL_PK),
                      TRAININGS_EMPLOYEES.TREM_TRNG_FK.eq(this.parameters.get(QueryParams.SESSION)));
      }

      return query;
    }
  }

  private SelectQuery<Record> scopeSitesImpl() {
    try (final SelectQuery<Record> query = DSL.select().getQuery()) {
      query.addSelect(SITES.fields());
      query.addFrom(SITES);
      query.addConditions(SITES.SITE_PK.ne(Constants.DECOMMISSIONED_SITE));

      if (this.parameters.has(QueryParams.SITE)) {
        if (!this.restrictions.canAccessSite(this.parameters.getRaw(QueryParams.SITE))) {
          throw new ForbiddenException();
        }

        query.addConditions(SITES.SITE_PK.eq(this.parameters.get(QueryParams.SITE)));
      } else if (!this.restrictions.canAccessAllSites()) {
        if (this.restrictions.getAccessibleSites().isEmpty()) {
          throw new ForbiddenException();
        }

        query.addConditions(SITES.SITE_PK.in(this.restrictions.getAccessibleSites()));
      }

      return query;
    }
  }
}
