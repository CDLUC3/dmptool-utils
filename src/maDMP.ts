import { Validator } from 'jsonschema';
import { Logger } from 'pino';
import { ConnectionParams, queryTable } from './rds';
import {
  DisplayLogic,
  DisplayLogicAnswer,
  DisplayLogicGroup,
  findHiddenQuestionIds
} from './displayLogic';
import {
  convertMySQLDateTimeToRFC3339,
  currentDateAsString,
  ensureHttpsProtocol,
  EnvironmentEnum,
  isNullOrUndefined,
  isValidDate,
  normaliseHttpProtocol,
  removeNullAndUndefinedFromObject,
} from "./general";
import {
  AnyResearchOutputTableColumnAnswerType,
  CheckboxesAnswerType,
  DateAnswerType,
  DMPToolDMPType,
  DMPToolExtensionSchema,
  DMPToolExtensionType,
  LicenseSearchAnswerType,
  MetadataStandardSearchAnswerType,
  NumberWithContextAnswerType,
  RadioButtonsAnswerType,
  RDA_COMMON_STANDARD_VERSION,
  RDACommonStandardDMPJSONSchema,
  RepositorySearchAnswerType,
  ResearchOutputTableAnswerType,
  ResearchOutputTableRowAnswerType,
  SelectBoxAnswerType,
  TextAnswerType,
  TextAreaAnswerType
} from "@dmptool/types";
import {
  DMPExtensionFunderOpportunityType,
  DMPExtensionFunderProjectType,
  DMPExtensionNarrative,
  DMPExtensionNarrativeQuestion,
  DMPExtensionNarrativeSection,
  LoadFundingInfo,
  LoadMemberInfo,
  LoadPlanInfo,
  LoadProjectInfo,
  LoadRelatedWorkInfo,
  RDACommonStandardAffiliation,
  RDACommonStandardAlternateIdentifier,
  RDACommonStandardContact,
  RDACommonStandardContributor,
  RDACommonStandardDataset,
  RDACommonStandardFunding,
  RDACommonStandardIdentifierType,
  RDACommonStandardProject,
  RDACommonStandardRelatedWork,
  StandardIdentifierType,
} from "./maDMPTypes";

const ROR_REGEX = /^https?:\/\/ror\.org\/[0-9a-zA-Z]+$/;

const DOI_REGEX = /^(https?:\/\/)?(doi\.org\/)?(doi:)?(10\.\d{4,9}\/[-._;()/:\w]+)$/;

const ORCID_REGEX = /^(https?:\/\/)?(www\.|pub\.)?(sandbox\.)?(orcid\.org\/)?([0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X])$/;

class DMPValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'DMPValidationError';
  }
}

/**
 * Ensure that the ORCID is in the correct format (https://orcid.org/0000-0000-0000-0000)
 *
 * @param env the current environment
 * @param orcidIn the ORCID to check
 * @returns the ORCID in the correct format or null if it is not in the correct format
 */
function formatORCID(env: EnvironmentEnum, orcidIn: string): string | null {
  // If it is blank or already in the correct format, return it
  if (orcidIn && (orcidIn.match(ORCID_REGEX) && orcidIn.startsWith('http'))) {
    return normaliseHttpProtocol(orcidIn);
  }

  const baseURL: string = env && ['stg', 'prd'].includes(env)
    ? 'https://orcid.org/'
    : 'https://sandbox.orcid.org/';

  // If it matches the ORCID format but didn't start with http then its just the id
  if (orcidIn && orcidIn.match(ORCID_REGEX)) {
    return normaliseHttpProtocol(
      `${baseURL}${orcidIn.split('/').pop()}`
    );
  }

  // Otherwise it's not an ORCID
  return null;
}

/**
 * Determine the identifier type for the given URI string
 *
 * @param uri the URI string to check
 * @returns the RDA Common Standard identifier type for the given URI string
 */
function determineIdentifierType(uri: string): string {
  if (isNullOrUndefined(uri)) {
    return StandardIdentifierType.OTHER;
  }
  if (uri.match(ORCID_REGEX)) {
    return StandardIdentifierType.ORCID;
  } else if (uri.match(DOI_REGEX)) {
    return StandardIdentifierType.DOI;
  } else if (uri.match(ROR_REGEX)) {
    return StandardIdentifierType.ROR;
  } else if (uri.startsWith('http')) {
    return StandardIdentifierType.URL;
  } else {
    return StandardIdentifierType.OTHER;
  }
}

/**
 * Function to convert a PlanFunding status to an RDA Common Standard funding_status
 *
 * @param status the PlanFunding status to convert
 * @returns the RDA Common Standard funding_status
 */
// Helper function to convert a ProjectFundingStatus to a DMPFundingStatus
function planFundingStatusToDMPFundingStatus(status: string): string {
  switch (status) {
    case 'DENIED':
      return 'rejected';
    case 'GRANTED':
      return 'granted';
    default:
      return 'planned';
  }
}

/**
 * Function to convert a 5 character language code (e.g. en-US) to a 3 character code (e.g. eng)
 *
 * @param language the 5 character language code to convert
 * @returns the 3 character language code
 */
function convertFiveCharToThreeChar(language: string): string {
  switch (language) {
    case 'pt-BR':
      return 'por';
    default:
      return 'eng';
  }
}

/**
 * Function to generate the base of an internal ID namespace
 *
 * @param applicationName the name of the application/service
 * @param projectId the Project ID to use for the internal ID namespace
 * @param planId the Plan ID to use for the internal ID namespace
 * @returns the base of the internal ID namespace
 */
function internalIdBase(
  applicationName: string,
  projectId: number,
  planId: number
): string {
  return `${applicationName}.projects.${projectId}.dmp.${planId}`
}

/**
 * Fetch the default MemberRole from the MySQL database
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @returns the default MemberRole as a string (or undefined if there is no default)
 */
const loadDefaultMemberRole = async (
  rdsConnectionParams: ConnectionParams
): Promise<string | undefined> => {
  const sql = 'SELECT * FROM memberRoles WHERE isDefault = 1';
  rdsConnectionParams.logger.debug({ sql }, 'Fetching default role');
  const resp = await queryTable(
    rdsConnectionParams,
    sql,
    []
  );
  if (resp && Array.isArray(resp.results) && resp.results.length > 0) {
    return resp.results[0].uri;
  }
  return undefined;
}

/**
 * Fetches the Plan information needed to construct the DMP Common Standard from
 * the MySQL database
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param planId the Plan ID to fetch the Plan information for
 * @returns the Plan information needed to construct the DMP Common Standard
 */
// Fetch the Plan info needed from the MySQL database
const loadPlanInfo = async (
  rdsConnectionParams: ConnectionParams,
  planId: number
): Promise<LoadPlanInfo | undefined> => {
  const sql = `
    SELECT id, dmpId, projectId, versionedTemplateId,
           createdById, created, modifiedById, modified, title,
           status, visibility, featured, registeredById, registered,
           languageId
    FROM plans
    WHERE id = ?
  `;
  rdsConnectionParams.logger.debug({ planId, sql }, 'Fetching plan information');
  const resp = await queryTable(
    rdsConnectionParams,
    sql,
    [planId.toString()]
  );
  if (resp && Array.isArray(resp.results) && resp.results.length > 0) {
    return resp.results[0];
  }
  return undefined;
}

/**
 * Fetches the Project information needed to construct the DMP Common Standard
 * from the MySQL database
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param projectId the Project ID to fetch the Project information for
 * @returns the Project information needed to construct the DMP Common Standard
 */
const loadProjectInfo = async (
  rdsConnectionParams: ConnectionParams,
  projectId: number
): Promise<LoadProjectInfo | undefined> => {
  const sql = `
    SELECT id, title, abstractText, startDate, endDate
    FROM projects
    WHERE id = ?
  `;
  rdsConnectionParams.logger.debug({ projectId, sql }, 'Fetching project information');
  const resp = await queryTable(
    rdsConnectionParams,
    sql,
    [projectId.toString()]
  );
  if (resp && Array.isArray(resp.results) && resp.results.length > 0) {
    return resp.results[0];
  }
  return undefined;
}

/**
 * Fetches the PlanFunding information needed to construct the DMP Common Standard
 * from the MySQL database
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param planId the Plan ID to fetch the PlanFunding information for
 * @returns the Funding information needed to construct the DMP Common Standard
 */
const loadFundingInfo = async (
  rdsConnectionParams: ConnectionParams,
  planId: number
): Promise<LoadFundingInfo[]> => {
  const sql = `
    SELECT pf.id, a.uri, a.name, prf.status, prf.grantId,
           prf.funderProjectNumber, prf.funderOpportunityNumber
    FROM planFundings pf
      LEFT JOIN projectFundings prf ON pf.projectFundingId = prf.id
      LEFT JOIN affiliations a ON prf.affiliationId = a.uri
    WHERE pf.planId = ?
  `;
  rdsConnectionParams.logger.debug({ planId, sql }, 'Fetching plan funding information');
  const resp = await queryTable(
    rdsConnectionParams,
    sql,
    [planId.toString()]
  );
  if (resp && Array.isArray(resp.results) && resp.results.length > 0) {
    const fundings = resp.results.filter((row) => !isNullOrUndefined(row));
    fundings.forEach((funding) =>
      funding.status = planFundingStatusToDMPFundingStatus(funding.status)
    )
    return fundings;
  }
  return [];
}

/**
 * Fetches the Plan's owner information needed to construct the DMP Common Standard
 * from the MySQL database
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param ownerId the user id for the plan's owner
 * @returns the contact information needed to construct the DMP Common Standard
 */
async function loadContactFromPlanOwner(
  rdsConnectionParams: ConnectionParams,
  ownerId: number
): Promise<LoadMemberInfo | undefined> {
  const sql = `
    SELECT u.id, u.givenName, u.surName, u.orcid, a.uri, a.name,
           (SELECT ue.email
            FROM userEmails ue
            WHERE ue.userId = u.id AND ue.isPrimary = 1 LIMIT 1) as email
    FROM users u
      LEFT JOIN affiliations a ON u.affiliationId = a.id
    WHERE u.id = ?
  `;

  rdsConnectionParams.logger.debug({ ownerId, sql }, 'Fetching plan owner information');
  const resp = await queryTable(
    rdsConnectionParams,
    sql,
    [ownerId.toString()]
  );
  if (resp && Array.isArray(resp.results) && resp.results.length > 0) {
    return resp.results.filter((row) => !isNullOrUndefined(row))[0];
  }
  return undefined;
}

/**
 * Fetches the PlanMember information needed to construct the DMP Common Standard
 * from the MySQL database
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param planId the Plan ID to fetch the PlanMember information for
 * @returns the contributor information needed to construct the DMP Common Standard
 */
const loadMemberInfo = async (
  rdsConnectionParams: ConnectionParams,
  planId: number
): Promise<LoadMemberInfo[] | []> => {
  const sql = `
    SELECT pc.id, a.uri, a.name, pctr.email, pctr.givenName, pctr.surName,
           pctr.orcid, pc.isPrimaryContact,
           CONCAT('["', GROUP_CONCAT(r.uri SEPARATOR '","'), '"]') as roles
    FROM planMembers pc
      LEFT JOIN planMemberRoles pcr ON pc.id = pcr.planMemberId
        LEFT JOIN memberRoles r ON pcr.memberRoleId = r.id
      LEFT JOIN projectMembers pctr ON pc.projectMemberId = pctr.id
        LEFT JOIN affiliations a ON pctr.affiliationId = a.uri
    WHERE pc.planId = ?
    GROUP BY pc.id, a.uri, a.name, pctr.email, pctr.givenName, pctr.surName,
      pctr.orcid, pc.isPrimaryContact;
  `;

  rdsConnectionParams.logger.debug({ planId, sql }, 'Fetching plan member information');
  const resp = await queryTable(
    rdsConnectionParams,
    sql,
    [planId.toString()]
  );
  if (resp && Array.isArray(resp.results) && resp.results.length > 0) {
    return resp.results.filter((row) => !isNullOrUndefined(row));
  }
  return [];
}

/**
 * Returns a default RDA Common Standard Dataset entry for the DMP.
 * This is used when the Plan has no Answers to a Research Outputs question.
 *
 * @param applicationName the name of the application/service
 * @param projectId the Project ID to use for the Dataset entry
 * @param planId the Plan ID to use for the Dataset entry
 * @returns a generic default Dataset entry
 */
const defaultDataset = (
  applicationName: string,
  projectId: number,
  planId: number
): RDACommonStandardDataset => {
  return {
    dataset_id: {
      identifier: `${internalIdBase(applicationName, projectId, planId)}.outputs.1`,
      type: StandardIdentifierType.OTHER
    },
    personal_data: 'unknown',
    sensitive_data: 'unknown',
    title: 'Generic Dataset',
    type: 'dataset'
  }
}

/**
 * Fetches the Dataset information needed to construct the DMP Common Standard
 * from the MySQL database this information is extracted from the Answers table
 * for Research Output Questions
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param applicationName the name of the application/service
 * @param projectId the Project ID to fetch the Dataset information for
 * @param planId the Plan ID to fetch the Dataset information for
 * @param language the language to use for the Dataset information
 * @param hiddenQuestionIds the ids of the BASE questions (versionedQuestions) hidden by their
 * display logic. Research outputs entered on a hidden question are ignored
 * @returns the dataset information needed to construct the DMP Common Standard
 */
const loadDatasetInfo = async (
  rdsConnectionParams: ConnectionParams,
  applicationName: string,
  projectId: number,
  planId: number,
  language = 'eng',
  hiddenQuestionIds = new Set<number>()
): Promise<RDACommonStandardDataset[] | []> => {
  const datasets: RDACommonStandardDataset[] = [];
  const sql = `
    SELECT a.versionedQuestionId, a.json
    FROM answers a
    WHERE a.planId = ?
      AND a.json LIKE '%"researchOutputTable"%';
  `;

  rdsConnectionParams.logger.debug({ projectId, planId, sql }, 'Fetching research output information');
  const resp = await queryTable(
    rdsConnectionParams,
    sql,
    [planId.toString()]
  );
  // Ignore the research outputs entered on a question that is hidden by its display logic
  const results: any[] = resp && Array.isArray(resp.results)
    ? resp.results.filter((result) => !hiddenQuestionIds.has(result.versionedQuestionId))
    : [];

  // There would typically only be one research outputs question per plan, but
  // we need to allow for multiples just in case.
  if (results.length > 0) {
    for (const result of results) {
      // Extract the column headings and the rows. The answers.json column is a MySQL JSON column,
      // which mysql2 returns as an object, but allow for a JSON string as well
      const json: ResearchOutputTableAnswerType | undefined = typeof result.json === 'string'
        ? JSON.parse(result.json)
        : result.json;
      const rows = Array.isArray(json?.answer) ? json.answer : [];
      const lang = language === 'eng' ? 'eng' : convertFiveCharToThreeChar(language);

      // Loop through the rows and construct the RDA Common Standard Dataset object
      for (let idx = 0; idx < rows.length; idx++) {
        datasets.push(buildDataset(applicationName, idx, rows[idx], projectId, planId, lang));
      }
    }
  }

  // Use the default dataset if no research outputs were defined, which is
  // equivalent to the DMP having no answers to a Research Outputs question
  if (datasets.length === 0) {
    rdsConnectionParams.logger.debug({ projectId, planId }, 'Using the default dataset');
    return [defaultDataset(applicationName, projectId, planId)];
  }

  return datasets;
}

/**
 * Builds the RDA Common Standard Alternate Identifier entries for the DMP
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param planId the Plan ID to fetch the Alternate Identifier information for
 * @returns the RDA Common Standard Alternate Identifier entries for the DMP
 */
const loadAlternateIdentifiersInfo = async (
  rdsConnectionParams: ConnectionParams,
  planId: number
): Promise<RDACommonStandardAlternateIdentifier[] | []> => {
  const sql = `SELECT alternateIdentifier FROM alternateIdentifiers WHERE planId = ?;`;
  rdsConnectionParams.logger.debug({ planId, sql }, 'Fetching alternate identifier information');
  const resp = await queryTable(
    rdsConnectionParams,
    sql,
    [planId.toString()]
  );
  if (resp && Array.isArray(resp.results) && resp.results.length > 0) {
    const alts = resp.results.filter((row) => !isNullOrUndefined(row));
    // Determine the identifier types
    return alts.map((alt: { alternateIdentifier: string }) => {
      const id: string = alt.alternateIdentifier;
      return {
        identifier: id,
        type: determineIdentifierType(id),
      };
    });
  }
  return [];
}

/**
 * Builds the RDA Common Standard Related Identifier entries for the DMP
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param planId the Plan ID to fetch the Related Works information for
 * @returns the RDA Common Standard Related Identifier entries for the DMP
 */
const loadRelatedWorksInfo = async (
  rdsConnectionParams: ConnectionParams,
  planId: number
): Promise<RDACommonStandardRelatedWork[] | []> => {
  const sql = `
    SELECT w.doi AS identifier, LOWER(wv.workType) AS workType, LOWER(rw.relationType) AS relationType
    FROM relatedWorks rw
      JOIN workVersions wv ON rw.workVersionId = wv.id
        JOIN works w ON wv.workId = w.id
    WHERE rw.planId = ? AND rw.status = 'ACCEPTED';
  `;

  rdsConnectionParams.logger.debug({ planId, sql }, 'Fetching related works information');
  const resp = await queryTable(
    rdsConnectionParams,
    sql,
    [planId.toString()]
  );
  if (resp && Array.isArray(resp.results) && resp.results.length > 0) {
    const works = resp.results.filter((row) => !isNullOrUndefined(row));
    // Determine the identifier types
    return works.map((work: LoadRelatedWorkInfo) => {
      return {
        relation_type: work.relationType ?? 'cites',
        identifier: work.identifier,
        type: determineIdentifierType(work.identifier),
        resource_type: work.workType ?? 'dataset',
      };
    });
  }
  return [];
}

/**
 * Builds the DMP Tool Narrative extension for the DMP
 *
 * @param rdssConnectionParams the connection parameters for the MySQL database
 * @param planId the Plan ID to fetch the narrative information for
 * @returns the DMP Tool Narrative extension for the DMP
 */

// Fetches the BASE narrative information (template/sections/questions) for the Plan.
const SQL_NARRATIVE_BASE = `
  SELECT t.id templateId, t.name templateTitle, t.description templateDescription,
         t.version templateVersion,
         s.id sectionId, s.name sectionTitle, s.introduction sectionDescription,
         s.displayOrder sectionOrder, q.id questionId, q.questionText questionText,
         q.json questionJSON, q.displayOrder questionOrder,
         a.id answerId, a.json answerJSON
  FROM plans p
    INNER JOIN versionedTemplates t ON p.versionedTemplateId = t.id
      LEFT JOIN versionedSections s ON s.versionedTemplateId = t.id
        LEFT JOIN versionedQuestions q ON q.versionedSectionId = s.id
          LEFT JOIN answers a ON a.versionedQuestionId = q.id AND p.id = a.planId
  WHERE p.id = ?
  ORDER BY s.displayOrder, q.displayOrder;
`;

// Fetches the versionedTemplateCustomizationId the Plan was pinned to when it was created (if one exists).
// This keeps the customizations with the Plan even if the creator's affiliation or the customization changes later.
const SQL_NARRATIVE_CUSTOMIZATION_ID = `
  SELECT p.versionedTemplateCustomizationId
  FROM plans p
  WHERE p.id = ?;
`;

// Fetches the CUSTOM section narrative information for the Plan.
// This includes the pinning information needed to correctly inject the custom
// sections/questions into the BASE structure.
const SQL_NARRATIVE_CUSTOM_SECTIONS = `
  SELECT
    vcs.id AS versionedCustomSectionId,
    vcs.customSectionId,
    vcs.name AS customSectionName,
    vcs.pinnedVersionedSectionType AS pinSectionType,
    vcs.pinnedVersionedSectionId AS pinSectionId,
    vcq.id AS versionedCustomQuestionId,
    vcq.customQuestionId,
    vcq.questionText AS customQuestionText,
    vcq.json AS customQuestionJSON,
    vcq.pinnedVersionedQuestionType AS pinQuestionType,
    vcq.pinnedVersionedQuestionId AS pinQuestionId,
    a.id AS answerId,
    a.json AS answerJSON
  FROM versionedTemplateCustomizations vtc
    JOIN versionedCustomSections vcs
      ON vcs.versionedTemplateCustomizationId = vtc.id
      LEFT JOIN versionedCustomQuestions vcq
        ON vcq.versionedTemplateCustomizationId = vtc.id
        AND vcq.versionedSectionType = 'CUSTOM'
        AND vcq.versionedSectionId = vcs.customSectionId
        LEFT JOIN answers a
          ON a.versionedCustomSectionId = vcs.id
          AND a.versionedCustomQuestionId = vcq.id
          AND a.planId = ?
  WHERE vtc.id = ?
  ORDER BY vcs.pinnedVersionedSectionType, vcs.pinnedVersionedSectionId,
           vcq.pinnedVersionedQuestionType, vcq.pinnedVersionedQuestionId;
`;

// Fetches the CUSTOM question narrative information for the Plan that are pinned to BASE sections.
// Any pinned to Custom sections are retrieved from above query.
const SQL_NARRATIVE_CUSTOM_QUESTIONS = `
  SELECT
    vcq.id AS versionedCustomQuestionId,
    vcq.customQuestionId,
    vcq.questionText AS customQuestionText,
    vcq.json AS customQuestionJSON,
    vcq.versionedSectionId AS baseSectionId,
    vcq.pinnedVersionedQuestionType AS pinQuestionType,
    vcq.pinnedVersionedQuestionId AS pinQuestionId,
    a.id AS answerId,
    a.json AS answerJSON
  FROM versionedTemplateCustomizations vtc
    JOIN versionedCustomQuestions vcq
      ON vcq.versionedTemplateCustomizationId = vtc.id
      AND vcq.versionedSectionType = 'BASE'
      LEFT JOIN answers a
        ON a.versionedSectionId = vcq.versionedSectionId
        AND a.versionedCustomQuestionId = vcq.id
        AND a.planId = ?
  WHERE vtc.id = ?
  ORDER BY vcq.pinnedVersionedQuestionType, vcq.pinnedVersionedQuestionId;
`;

// Fetches the display (conditional) logic for the BASE questions on the Plan's template.
// Note that versionedQuestionConditionGroups.triggerQuestionId references questions.id
// so we need to resolve it to the versionedQuestion on the same versionedTemplate.
const SQL_DISPLAY_LOGIC = `
  SELECT vq.id AS versionedQuestionId,
    vq.displayLogicAction, vq.displayLogicMatchType,
    vqcg.id AS groupId, tvq.id AS triggerVersionedQuestionId,
    vqc.conditionType, vqc.conditionMatch
  FROM plans p
    JOIN versionedQuestions vq ON vq.versionedTemplateId = p.versionedTemplateId
      JOIN versionedQuestionConditionGroups vqcg ON vqcg.versionedQuestionId = vq.id
        LEFT JOIN versionedQuestionConditions vqc
          ON vqc.versionedQuestionConditionGroupId = vqcg.id
        LEFT JOIN versionedQuestions tvq
          ON tvq.questionId = vqcg.triggerQuestionId
          AND tvq.versionedTemplateId = vq.versionedTemplateId
  WHERE p.id = ?;
`;

// Fetches the BASE questions on the Plan's template in display order along with the Plan's answers.
const SQL_DISPLAY_LOGIC_ANSWERS = `
  SELECT q.id AS versionedQuestionId, a.json AS answerJSON
  FROM plans p
    JOIN versionedSections s ON s.versionedTemplateId = p.versionedTemplateId
      JOIN versionedQuestions q ON q.versionedSectionId = s.id
        LEFT JOIN answers a ON a.versionedQuestionId = q.id AND a.planId = p.id
  WHERE p.id = ?
  ORDER BY s.displayOrder, q.displayOrder;
`;

/**
 * Groups the SQL_DISPLAY_LOGIC rows into the display logic for each versionedQuestion.
 *
 * @param rows the rows returned by SQL_DISPLAY_LOGIC
 * @returns a map of versionedQuestionId to its display logic
 */
function buildDisplayLogicMap(rows: any[]): Map<number, DisplayLogic> {
  const logicMap = new Map<number, DisplayLogic>();
  const groupMap = new Map<number, DisplayLogicGroup>();

  for (const row of rows) {
    if (row.versionedQuestionId == null || row.groupId == null) continue;

    let logic = logicMap.get(row.versionedQuestionId);
    if (!logic) {
      logic = {
        action: row.displayLogicAction ?? 'SHOW_QUESTION',
        matchType: row.displayLogicMatchType ?? 'ANY',
        groups: [],
      };
      logicMap.set(row.versionedQuestionId, logic);
    }

    let group = groupMap.get(row.groupId);
    if (!group) {
      group = { triggerQuestionId: row.triggerVersionedQuestionId ?? null, conditions: [] };
      groupMap.set(row.groupId, group);
      logic.groups.push(group);
    }

    if (row.conditionType != null) {
      group.conditions.push({ conditionType: row.conditionType, conditionMatch: row.conditionMatch ?? null });
    }
  }
  return logicMap;
}

/**
 * Determines which of the Plan's BASE questions (versionedQuestions) are hidden by their display
 * (conditional) logic. See displayLogic.ts for the rules.
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param planId the Plan ID
 * @returns the ids of the hidden versionedQuestions (empty if none)
 */
const loadHiddenQuestionIds = async (
  rdsConnectionParams: ConnectionParams,
  planId: number
): Promise<Set<number>> => {
  rdsConnectionParams.logger.debug({ planId }, 'Fetching display logic information');
  const logicRows = await queryTable(rdsConnectionParams, SQL_DISPLAY_LOGIC, [planId.toString()]);
  const logicMap = buildDisplayLogicMap(Array.isArray(logicRows?.results) ? logicRows.results : []);

  // Most templates have no display logic, so skip loading the answers
  if (logicMap.size === 0) return new Set<number>();

  const answerRows = await queryTable(rdsConnectionParams, SQL_DISPLAY_LOGIC_ANSWERS, [planId.toString()]);
  const rows: any[] = Array.isArray(answerRows?.results) ? answerRows.results : [];
  const answers = new Map<number, DisplayLogicAnswer>();
  for (const row of rows) {
    if (row.answerJSON != null) answers.set(row.versionedQuestionId, row.answerJSON);
  }

  return findHiddenQuestionIds(rows.map((row) => row.versionedQuestionId), logicMap, answers);
};

/**
 * Removes the hidden BASE questions from the narrative sections.
 *
 * @param sections the narrative sections (modified in place)
 * @param hiddenQuestionIds the ids of the hidden versionedQuestions
 */
function removeHiddenQuestions(
  sections: DMPExtensionNarrativeSection[],
  hiddenQuestionIds: Set<number>
): void {
  if (hiddenQuestionIds.size === 0) return;

  for (const section of sections) {
    section.question = section.question.filter((question) =>
      question.type !== 'BASE' || !hiddenQuestionIds.has(question.id)
    );
  }
}

/**
 * Builds the base DMPExtensionNarrative structure from SQL_NARRATIVE_BASE rows.
 * Sections and questions are typed as BASE.
 */
function buildBaseNarrative(rows: any[]): DMPExtensionNarrative {
  const first = rows[0];
  const narrative: DMPExtensionNarrative = {
    id: first.templateId,
    title: first.templateTitle,
    description: first.templateDescription ?? undefined,
    version: first.templateVersion,
    section: [],
  };

  const sectionMap = new Map<number, DMPExtensionNarrativeSection>();

  for (const row of rows) {
    if (row.sectionId == null) continue;

    let section = sectionMap.get(row.sectionId);
    if (!section) {
      section = {
        type: 'BASE',
        id: row.sectionId,
        title: row.sectionTitle,
        description: row.sectionDescription ?? undefined,
        order: row.sectionOrder ?? 0,
        question: [],
      };
      sectionMap.set(row.sectionId, section);
      narrative.section.push(section);
    }

    if (row.questionId != null) {
      section.question.push({
        type: 'BASE',
        id: row.questionId,
        text: row.questionText,
        order: row.questionOrder ?? 0,
        answer: row.answerJSON != null
          ? { id: row.answerId, json: row.answerJSON }
          : undefined,
      });
    }
  }

  return narrative;
}

/**
 * Splices custom sections (and their nested custom questions) from
 * SQL_NARRATIVE_CUSTOM_SECTIONS rows into the sections array using pin logic.
 *
 * Pin logic:
 *  - null pinSectionId → unshift to front
 *  - otherwise find the section where type === pinSectionType && id === pinSectionId,
 *    then splice in immediately after it (fallback: push to end)
 *
 * Rows are already ordered by pinnedVersionedSectionType / pinnedVersionedSectionId
 * from the SQL ORDER BY clause, which ensures sequential pinning works correctly.
 */
function injectCustomSections(
  sections: DMPExtensionNarrativeSection[],
  customRows: any[]
): void {
  // Group rows by versionedCustomSectionId to build section objects with nested questions
  const sectionMap = new Map<number, DMPExtensionNarrativeSection>();
  const sectionOrder: number[] = [];

  for (const row of customRows) {
    if (row.versionedCustomSectionId == null) continue;

    if (!sectionMap.has(row.versionedCustomSectionId)) {
      sectionMap.set(row.versionedCustomSectionId, {
        type: 'CUSTOM',
        id: row.versionedCustomSectionId,
        title: row.customSectionName,
        order: 0,
        question: [],
      });
      sectionOrder.push(row.versionedCustomSectionId);
    }

    if (row.versionedCustomQuestionId != null) {
      // eslint-disable-next-line @typescript-eslint/no-non-null-assertion
      sectionMap.get(row.versionedCustomSectionId)!.question.push({
        type: 'CUSTOM',
        id: row.versionedCustomQuestionId,
        text: row.customQuestionText,
        order: 0,
        answer: row.answerJSON != null
          ? { id: row.answerId, json: row.answerJSON }
          : undefined,
      });
    }
  }

  // Inject each custom section in the order determined by the SQL ordering
  for (const sectionId of sectionOrder) {
    const newSection = sectionMap.get(sectionId);
    if (!newSection) continue;
    // Use the first row for this section to get pin metadata
    const pinRow = customRows.find(r => r.versionedCustomSectionId === sectionId);

    if (pinRow.pinSectionId == null) {
      sections.unshift(newSection);
    } else {
      const index = sections.findIndex(
        s => s.type === pinRow.pinSectionType && s.id === pinRow.pinSectionId
      );
      if (index !== -1) {
        sections.splice(index + 1, 0, newSection);
      } else {
        sections.push(newSection);
      }
    }
  }
}

/**
 * Splices custom questions from SQL_NARRATIVE_CUSTOM_QUESTIONS rows into their
 * respective BASE sections using pin logic.
 *
 * Pin logic:
 *  - null pinQuestionId → unshift within the target section
 *  - otherwise find the question where type === pinQuestionType && id === pinQuestionId,
 *    then splice in immediately after it (fallback: push to end of section)
 *
 * Rows are already ordered by pinnedVersionedQuestionType / pinnedVersionedQuestionId
 * from the SQL ORDER BY clause, which ensures sequential pinning works correctly.
 */
function injectCustomQuestionsIntoBaseSections(
  sections: DMPExtensionNarrativeSection[],
  customRows: any[]
): void {
  for (const row of customRows) {
    const section = sections.find(s => s.type === 'BASE' && s.id === row.baseSectionId);

    const newQuestion: DMPExtensionNarrativeQuestion = {
      type: 'CUSTOM',
      id: row.versionedCustomQuestionId,
      text: row.customQuestionText,
      order: 0,
      answer: row.answerJSON != null
        ? { id: row.answerId, json: row.answerJSON }
        : undefined,
    };

    if (!section) {
      sections[sections.length - 1]?.question.push(newQuestion);
    } else if (row.pinQuestionId == null) {
      section.question.unshift(newQuestion);
    } else {
      const pinIdx = section.question.findIndex(
        q => q.type === row.pinQuestionType && q.id === row.pinQuestionId
      );
      if (pinIdx !== -1) {
        section.question.splice(pinIdx + 1, 0, newQuestion);
      } else {
        section.question.push(newQuestion);
      }
    }
  }
}

/**
 * Renumbers section and question display orders sequentially (0-based) after
 * all custom sections and questions have been injected.
 */
function renumberOrders(sections: DMPExtensionNarrativeSection[]): void {
  let sectionOrder = 1;
  for (const section of sections) {
    section.order = sectionOrder++;
    let questionOrder = 1;
    for (const question of section.question) {
      question.order = questionOrder++;
    }
  }
}

/**
 * Builds the DMP Tool Narrative extension for the DMP
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param planId the Plan ID to fetch the narrative information for
 * @param hiddenQuestionIds the ids of the BASE questions (versionedQuestions) hidden by their
 * display logic, which are left out of the narrative
 * @returns the DMP Tool Narrative extension for the DMP
 */
const loadNarrativeTemplateInfo = async (
  rdsConnectionParams: ConnectionParams,
  planId: number,
  hiddenQuestionIds = new Set<number>()
): Promise<DMPExtensionNarrative | undefined> => {
  // Step 1: base data and customization ID lookup in parallel
  rdsConnectionParams.logger.debug({ planId }, 'Fetching narrative base information');
  const [baseRows, customizationIdRow] = await Promise.all([
    queryTable(rdsConnectionParams, SQL_NARRATIVE_BASE, [planId.toString()]),
    queryTable(rdsConnectionParams, SQL_NARRATIVE_CUSTOMIZATION_ID, [planId.toString()]),
  ]);
  if (!baseRows?.results?.length) return undefined;

  const versionedTemplateCustomizationId = customizationIdRow?.results?.[0]?.versionedTemplateCustomizationId ?? null;

  // Step 2: fetch custom sections/questions in parallel (only if the Plan was created from a customized template)
  let customSectionRows: { results: any[], fields: any[] } = { results: [], fields: [] };
  let customQuestionRows: { results: any[], fields: any[] } = { results: [], fields: [] };
  if (versionedTemplateCustomizationId) {
    rdsConnectionParams.logger.debug(
      { planId, versionedTemplateCustomizationId },
      'Fetching narrative customization information'
    );
    [customSectionRows, customQuestionRows] = await Promise.all([
      queryTable(rdsConnectionParams, SQL_NARRATIVE_CUSTOM_SECTIONS,
        [planId.toString(), versionedTemplateCustomizationId.toString()]),
      queryTable(rdsConnectionParams, SQL_NARRATIVE_CUSTOM_QUESTIONS,
        [planId.toString(), versionedTemplateCustomizationId.toString()]),
    ]);
  }

  // Step 3: build base structure
  const narrative = buildBaseNarrative(baseRows.results);

  // Step 4: inject custom sections using pin logic
  //   pin target: type === pinSectionType && id === pinSectionId (from versionedSections)
  //   null pinSectionId → unshift to front
  injectCustomSections(narrative.section, customSectionRows.results);

  // Step 5: inject custom questions into base sections using pin logic
  //   baseSectionId matches versionedSections.id in the existing section array
  //   null pinQuestionId → unshift within that section
  injectCustomQuestionsIntoBaseSections(narrative.section, customQuestionRows.results);

  // Step 6: remove any BASE questions hidden by their display (conditional) logic
  removeHiddenQuestions(narrative.section, hiddenQuestionIds);

  // Step 7: renumber display orders sequentially
  renumberOrders(narrative.section);

  return narrative;
};

/**
 * Builds the RDA Common Standard Contact entry for the DMP
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param env the current environment
 * @param plan the Plan information retrieve from the MySQL database
 * @param members the PlanMembers information retrieve from the MySQL database
 * @returns the RDA Common Standard Contact entry for the DMP
 * @throws DMPValidationError if no primary contact is found for the DMP
 */
const buildContact = async (
  rdsConnectionParams: ConnectionParams,
  env: EnvironmentEnum,
  plan: LoadPlanInfo,
  members: LoadMemberInfo[]
): Promise<RDACommonStandardContact> => {
  // Extract the primary contact from the members
  const memberContact: LoadMemberInfo | undefined = members.find((c: LoadMemberInfo) => {
    return c?.isPrimaryContact
  });

  // If no primary contact is available, use the plan owner
  const primary: LoadMemberInfo | undefined = memberContact && memberContact.email
    ? memberContact
    : await loadContactFromPlanOwner(rdsConnectionParams, Number(plan.createdById));

  if (primary && primary.email) {
    const orcid: string | null = primary.orcid ? formatORCID(env, primary.orcid) : null;

    // Build the contact entry for the DMP
    const contactEntry: RDACommonStandardContact = {
      contact_id: [{
        identifier: orcid !== null ? orcid : primary.email,
        type: orcid !== null ? determineIdentifierType(orcid) : StandardIdentifierType.OTHER,
      }],
      mbox: primary.email,
      name: [primary.givenName, primary.surName].filter((n) => n).join(' ').trim(),
    }

    // Add the affiliation to the Contact if it exists
    if (primary.name) {
      const contactAffiliation: RDACommonStandardAffiliation = {
        name: primary.name
      };
      // Add the URI if it exists
      if (primary.uri) {
        contactAffiliation.affiliation_id = {
          identifier: primary.uri,
          type: determineIdentifierType(primary.uri),
        };
      }
      contactEntry.affiliation = [contactAffiliation];
    }
    return contactEntry;
  } else {
    throw new DMPValidationError('Unable to find a primary contact for the DMP');
  }
}

/**
 * Builds the RDA Common Standard Contributor array for the DMP from the PlanMembers
 *
 * @param applicationName the name of the application/service
 * @param env the current environment
 * @param planId the Plan ID
 * @param projectId the Project ID
 * @param members the PlanMembers information retrieve from the MySQL database
 * @param defaultRole the default role to use if the member doesn't have a role'
 * @returns the RDA Common Standard Contributor array for the DMP
 */
const buildContributors = (
  applicationName: string,
  env: EnvironmentEnum,
  planId: number,
  projectId: number,
  members: LoadMemberInfo[],
  defaultRole: string
): RDACommonStandardContributor[] | [] => {
  if (!Array.isArray(members) || members.length <= 0) {
    return [];
  }

  return members.map((member: LoadMemberInfo): RDACommonStandardContributor => {
    // Make sure that we always have roles as an array
    const roles = member.roles ? JSON.parse(member.roles) : [defaultRole];

    // Combine the member's given name and surname into a single name'
    const contrib = {
      name: [member.givenName, member.surName]
        .filter((n) => n).join(' ').trim(),
      role: roles,
    } as RDACommonStandardContributor;

    // Use the member's ORCID if it exists, otherwise generate a new one'
    const formatted: string | null = member.orcid ? formatORCID(env, member.orcid) : null;
    if (formatted !== null) {
      contrib.contributor_id = [{
        identifier: formatted,
        type: determineIdentifierType(formatted)
      }];
    } else {
      // RDA Common Standard requires an id so generate one
      contrib.contributor_id = [{
        identifier: `${internalIdBase(applicationName, projectId, planId)}.members.${member.id}`,
        type: StandardIdentifierType.OTHER
      }]
    }

    // Add the affiliation to the Contributor if it exists
    if (member.name && member.uri) {
      contrib.affiliation = [{
        name: member.name,
        affiliation_id: {
          identifier: member.uri,
          type: determineIdentifierType(member.uri),
        }
      }];
    }

    return contrib;
  });
}

/**
 * Builds the DMP Tool extensions to the RDA Common Standard
 *
 * @param rdsConnectionParams the connection parameters for the MySQL database
 * @param applicationName the name of the application/service
 * @param domainName the domain name of the DMP Tool
 * @param plan the Plan information retrieve from the MySQL database
 * @param project the Project information retrieve from the MySQL database
 * @param fundings the Funding information retrieve from the MySQL database
 * @param hiddenQuestionIds the ids of the BASE questions hidden by their display logic
 * @returns the DMP metadata with extensions from the DMP Tool
 */
const buildDMPToolExtensions = async (
  rdsConnectionParams: ConnectionParams,
  applicationName: string,
  domainName: string,
  plan: LoadPlanInfo,
  project: LoadProjectInfo,
  fundings: LoadFundingInfo[],
  hiddenQuestionIds = new Set<number>(),
): Promise<DMPToolExtensionType> => {
  const extensions: DMPToolExtensionType = {
    rda_schema_version: RDA_COMMON_STANDARD_VERSION,
    // Ignoring the `!` assertion here because we know we check the env variable
    // when the entrypoint function is called.
    // eslint-disable-next-line @typescript-eslint/no-non-null-assertion
    provenance: applicationName!,
    featured: plan.featured ? 'yes' : 'no',
    privacy: plan.visibility === 'PUBLIC' ? 'public' : 'private',
    status: plan.status?.toLowerCase() ?? 'draft',
  }

  // Generate the DMP Narrative
  const narrative = await loadNarrativeTemplateInfo(
    rdsConnectionParams,
    plan.id,
    hiddenQuestionIds
  );

  rdsConnectionParams.logger.debug({ narrative }, 'Loaded narrative information');

  // Fetch the research domain if one was specified
  const research_domain = project.dmptool_research_domain
    ? { name: project.dmptool_research_domain }
    : undefined;

  const funderProjects: DMPExtensionFunderProjectType[] = [];
  const funderOpportunities: DMPExtensionFunderOpportunityType[] = [];

  if (Array.isArray(fundings)) {
    const projectId: RDACommonStandardIdentifierType = {
      identifier: internalIdBase(applicationName, project.id, plan.id),
      type: StandardIdentifierType.OTHER
    };

    for (const funding of fundings) {
      // Determine the funder id
      const funderId: RDACommonStandardIdentifierType = funding.uri === undefined
        ? {
          identifier: `${internalIdBase(applicationName, project.id, plan.id)}.fundings.${funding.id}`,
          type: StandardIdentifierType.OTHER
        }
        : {
          identifier: funding.uri,
          type: funding.uri.match(ROR_REGEX)
            ? StandardIdentifierType.ROR
            : StandardIdentifierType.URL
        };

      // Define the Funder's project number if applicable. project_id and funder_id
      // are used to help tie the project_identifier to the correct
      // project[?].funding[?] in the RDA Common Standard.
      if (funding.funderProjectNumber) {
        funderProjects.push({
          project_id: projectId,
          funder_id: funderId,
          project_identifier: {
            identifier: funding.funderProjectNumber,
            type: funding.funderProjectNumber?.startsWith('http')
              ? StandardIdentifierType.URL
              : StandardIdentifierType.OTHER
          }
        });
      }

      // Define the Funder's opportunity number if applicable. project_id and
      // funder_id are used to help tie the opportunity_identifier to the correct
      // project[?].funding[?] in the RDA Common Standard.
      if (funding.funderOpportunityNumber) {
        funderOpportunities.push({
          project_id: projectId,
          funder_id: funderId,
          opportunity_identifier: {
            identifier: funding.funderOpportunityNumber,
            type: funding.funderOpportunityNumber?.startsWith('http')
              ? StandardIdentifierType.URL
              : StandardIdentifierType.OTHER
          }
        });
      }
    }
  }

  // Only add these properties if they have values we don't want 'undefined' or
  // 'null' in the JSON
  const regDate: string | null = convertMySQLDateTimeToRFC3339(plan.registered);
  if (!isNullOrUndefined(plan.registered) && regDate !== null) {
    extensions.registered = regDate;
  }
  if (!isNullOrUndefined(project.dmptool_research_domain) && research_domain !== undefined) {
    extensions.research_domain = research_domain;
  }
  if (funderProjects.length > 0) {
    extensions.funding_project = funderProjects;
  }
  if (funderOpportunities.length > 0) {
    extensions.funding_opportunity = funderOpportunities;
  }

  if (!isNullOrUndefined(narrative)) {
    const id = plan.dmpId.replace('https://doi.org/', '');

    extensions.narrative = {
      download_url: `${ensureHttpsProtocol(domainName)}/dmps/${id}/narrative`,
      template: narrative
    };
  }

  return extensions;
}

/**
 * Builds the Project and Funding info for the RDA Common Standard
 *
 * @param applicationName the name of the application/service
 * @param planId the Plan ID
 * @param project the Project information retrieve from the MySQL database
 * @param fundings the Funding information retrieve from the MySQL database
 * @returns the Project and Funding info for the RDA Common Standard
 */
const buildProject = (
  applicationName: string,
  planId: number,
  project: LoadProjectInfo,
  fundings: LoadFundingInfo[]
): RDACommonStandardProject | undefined => {
  if (isNullOrUndefined(project)) {
    return undefined;
  }

  // Filter out any funding info that has no funder name, then map the remaining
  // funding info to the RDA Common Standard format
  const fundingArray: RDACommonStandardFunding[] = fundings
    .filter((funding: LoadFundingInfo): boolean => !isBlank(funding?.name))
    .map((funding:LoadFundingInfo): RDACommonStandardFunding => {
      const grantIdObject = funding.grantId
        ? {
          identifier: funding.grantId,
          type: funding.grantId?.startsWith('http')
            ? StandardIdentifierType.URL
            : StandardIdentifierType.OTHER
        }
        : undefined;

      // RDA Common Standard requires the funder id to be present
      const funderIdObject = funding.uri
        ? {
          identifier: funding.uri,
          type: (funding).uri?.match(ROR_REGEX)
            ? StandardIdentifierType.ROR
            : StandardIdentifierType.URL
        }
        : {
          identifier: `${internalIdBase(applicationName, project.id, planId)}.fundings.${funding.id}`,
          type: StandardIdentifierType.OTHER
        };

      // The RDA Common Standard requires the funder name and status to be present
      return {
        name: (funding).name.trim(),
        funding_status: funding.status,
        grant_id: grantIdObject,
        funder_id: funderIdObject
      }
    });

  // Return the project and funding info in the RDA Common Standard format
  return {
    title: project.title,
    description: project.abstractText ?? undefined,
    start: isValidDate(project.startDate ?? '') ? project.startDate : undefined,
    end: isValidDate(project.endDate ?? '') ? project.endDate : undefined,
    project_id: [{
      identifier: internalIdBase(applicationName, project.id, planId),
      type: StandardIdentifierType.OTHER
    }],
    funding: fundingArray.length > 0 ? fundingArray : undefined
  };
}

// The allowed values for a Distribution's data_access in the RDA Common Standard
const DATA_ACCESS_LEVELS = ['open', 'shared', 'closed'];

/**
 * Determines whether a research output column answer was left blank.
 * @param val the answer value
 * @returns true if the value is null, undefined or an empty/whitespace-only string
 */
const isBlank = (val: unknown): boolean => {
  return isNullOrUndefined(val) || (typeof val === 'string' && val.trim() === '');
}

/**
 * Extracts the specified column from the columns of a ResearchOutputTable answer row.
 * @param id the ID of the column to extract
 * @param columns the columns of the answer row
 * @returns the specified column if it exists, otherwise undefined
 */
const findColumnById = (
  id: string,
  columns: AnyResearchOutputTableColumnAnswerType[]
): AnyResearchOutputTableColumnAnswerType | undefined => {
  return columns.find((col: AnyResearchOutputTableColumnAnswerType) => {
    return col?.commonStandardId === id
  });
}

/**
 * Converts the size + context into a byte size.
 *
 * @param size the NumberWithContextAnswerType
 * (e.g. `{ answer: { context: 'GB', value: 5 } }`) to convert
 * @returns the byte size if it could be converted, otherwise undefined
 */
const byteSizeToBytes = (size: NumberWithContextAnswerType): number | undefined => {
  // A value of 0 means the user left the File Size blank
  if (isNullOrUndefined(size) || isNullOrUndefined(size.answer?.value) || size.answer.value <= 0) {
    return undefined;
  }

  const multipliers: Record<string, number> = {
    'PB': 1e15,
    'TB': 1e12,
    'GB': 1e9,
    'MB': 1e6,
    'KB': 1e3,
  };

  const context = (size.answer.context ?? '').toUpperCase();
  // If the context has a match in our multipliers, use it, otherwise use 1 as a fallback
  const multiplier = multipliers[context] ?? 1;

  return size.answer.value * multiplier;
}

/**
 * Convert a @dmptool/types researchOutputTable answer row into an RDA Common
 * Standard Dataset object.
 *
 * @param applicationName the name of the application/service
 * @param rowIdx the index of the answer row
 * @param row the answer row
 * @param projectId the ID of the project that the dataset belongs to
 * @param planId the ID of the plan that the dataset belongs to
 * @param language the language of the dataset (defaults to 'eng')
 * @returns a RDA Common Standard Dataset object
 */
const buildDataset = (
  applicationName: string,
  rowIdx: number,
  row: ResearchOutputTableRowAnswerType,
  projectId: number,
  planId: number,
  language = 'eng'
): RDACommonStandardDataset => {
  const title = findColumnById('title', row.columns) as TextAnswerType;
  const desc = findColumnById('description', row.columns) as TextAreaAnswerType;
  const typ = findColumnById('type', row.columns) as SelectBoxAnswerType;
  const flags = findColumnById('data_flags', row.columns) as CheckboxesAnswerType;
  const access_date = findColumnById('issued', row.columns) as DateAnswerType;
  const access = findColumnById('data_access', row.columns) as RadioButtonsAnswerType;
  const byte_size = findColumnById('byte_size', row.columns) as NumberWithContextAnswerType;
  const host = findColumnById('host', row.columns) as RepositorySearchAnswerType;
  const meta = findColumnById('metadata', row.columns) as MetadataStandardSearchAnswerType;
  const license = findColumnById('license_ref', row.columns) as LicenseSearchAnswerType;

  // The large RDA Common Standard Research Output representation.
  // Any properties that are commented out are ones that we do not currently support.
  // Any column the user left blank is omitted since the RDA Common Standard only
  // requires the title, dataset_id, personal_data and sensitive_data.
  const datasetTitle = isBlank(title?.answer) ? `Dataset ${rowIdx + 1}` : title.answer;

  // Build the Metadata object from the Metadata Standards defined on the Research Output.
  // Entries without an ID are skipped because the metadata_standard_id is required
  const metadataStandards = (meta?.answer ?? []).filter((m) => !isBlank(m?.metadataStandardId));
  const metadata = metadataStandards.length === 0
    ? undefined
    : metadataStandards.map((m) => {
      return {
        description: isBlank(m.metadataStandardName) ? undefined : m.metadataStandardName,
        // RDA Common Standard requires the language, but we can't get it from
        // the metadata standard repository we use, so just default it
        language: 'eng',
        metadata_standard_id: [{
          identifier: m.metadataStandardId,
          type: determineIdentifierType(m.metadataStandardId)
        }]
      }
    });

  // Get the Anticipated Release Date for the dataset
  const issued = isBlank(access_date?.answer) ? undefined : access_date.answer;

  // Build the License object from the Licenses defined on the Research Output.
  // The license start_date is required, so use the Anticipated Release Date or,
  // if there isn't one, the current date. Entries without an ID are skipped.
  const licenseRefs = (license?.answer ?? []).filter((l) => !isBlank(l?.licenseId));
  const licenses = licenseRefs.length === 0
    ? undefined
    : licenseRefs.map((l) => {
      return {
        license_ref: l.licenseId,
        start_date: issued ?? currentDateAsString()
      }
    });

  // The data_access is required on a Distribution and must be one of the allowed
  // values. The form's 'restricted' option is the RDA Common Standard's 'shared',
  // and we default to the most conservative option if none was selected
  const accessLevel = access?.answer === 'restricted' ? 'shared' : access?.answer;
  const dataAccess = DATA_ACCESS_LEVELS.includes(accessLevel) ? accessLevel : 'closed';

  // Build the Distribution object from the Repositories defined on the Research Output.
  // Entries without an ID are skipped because the host title and url are required
  const repositories = (host?.answer ?? []).filter((h) => !isBlank(h?.repositoryId));
  const distribution = repositories.length === 0
    ? undefined
    : repositories.map((h) => {
      return {
        title: datasetTitle,
        // description: 'This is a test distribution',
        // access_url: 'https://example.com/dataset/123/distribution/123456789',
        // download_url: 'https://example.com/dataset/123/distribution/123456789/download',
        byte_size: isNullOrUndefined(byte_size) ? undefined : byteSizeToBytes(byte_size),
        // format: ['application/zip'],
        data_access: dataAccess,
        issued,
        license: licenses,
        host: {
          title: isBlank(h.repositoryName) ? h.repositoryId : h.repositoryName,
          // description: 'This is a test host',
          url: h.repositoryId,
          host_id: [{
            identifier: h.repositoryId,
            type: determineIdentifierType(h.repositoryId)
          }],
          // availability: '99.99',
          // backup_frequency: 'weekly',
          // backup_type: 'tapes',
          // certified_with: 'coretrustseal',
          // geo_location: 'US',
          // pid_system: ['doi', 'ark'],
          // storage_type: 'LTO-8 tape',
          // support_versioning: 'yes'
        }
      }
    });

  return {
    title: datasetTitle,
    type: isBlank(typ?.answer) ? 'dataset' : typ.answer,
    description: isBlank(desc?.answer) ? undefined : desc.answer,
    dataset_id: {
      identifier: `${internalIdBase(applicationName, projectId, planId)}.outputs.${rowIdx + 1}`,
      type: StandardIdentifierType.OTHER
    },
    personal_data: isNullOrUndefined(flags) ?
      'unknown'
      : (flags.answer.includes('personal') ? 'yes' : 'no'),
    sensitive_data: isNullOrUndefined(flags)
      ? 'unknown'
      : (flags.answer.includes('sensitive') ? 'yes' : 'no'),
    issued,
    language,
    metadata,
    distribution,
    // data_quality_assurance: [''],
    // is_reused: false,
    // keyword: ['test', 'dataset'],
    // preservation_statement: 'Statement about preservation',
    // security_and_privacy: [{
    //   title: 'Security and Privacy Statement',
    //   description: 'Description of security and privacy statement'
    // }],
    // alternate_identifier: [{
    //   identifier: 'https://example.com/dataset/123',
    //   type: 'url'
    // }],
    // technical_resource: [{
    //   name: 'Test Server',
    //   description: 'This is a test server',
    //   technical_resource_id: [{
    //     identifier: 'https://example.com/server/123',
    //     type: 'url'
    //  }],
    // }],
  }
}

/**
 * Validate the specified DMP metadata record against the RDA Common Standard
 * and DMP Tool extensions schema
 *
 * @param logger the logger to use for logging
 * @param dmp The DMP metadata record to validate
 * @returns the DMP metadata record if it is valid
 * @throws DMPValidationError if the record is invalid with the error message(s)
 */
export const validateRDACommonStandard = (
  logger: Logger,
  dmp: DMPToolDMPType
): DMPToolDMPType => {
  const validationErrors: string[] = [];
  const validator = new Validator();

  // Validate against the RDA Common Standard schema
  const rdaResult = validator.validate(dmp, RDACommonStandardDMPJSONSchema);
  if (rdaResult && rdaResult.errors.length > 0) {
    validationErrors.push(
      ...rdaResult.errors.map(e => `${e.path.join('.')} - ${e.message}`)
    )
  }

  if (validationErrors.length > 0) {
    const msg = `Invalid RDA Common Standard: ${validationErrors.join('; ')}`;
    logger.warn({ dmpId: dmp?.dmp?.dmp_id?.identifier }, msg);
    logger.warn({ dmp: dmp?.dmp }, 'Full DMP');
    throw new DMPValidationError(msg);
  }

  return dmp;
}

/**
 * Validate the specified DMP metadata record against the RDA Common Standard
 * and DMP Tool extensions schema
 *
 * @param logger the logger to use for logging
 * @param dmpId the id of the DMP
 * @param dmp The DMP metadata record to validate
 * @returns the DMP metadata record if it is valid
 * @throws DMPValidationError if the record is invalid with the error message(s)
 */
export const validateDMPToolExtensions = (
  logger: Logger,
  dmpId: string,
  dmp: DMPToolExtensionType
): DMPToolExtensionType => {
  const validationErrors: string[] = [];

  // Next validate against the DMP Tool extension schema
  const extResult = DMPToolExtensionSchema.safeParse(dmp);
  if (extResult && !extResult.success && extResult.error.issues?.length > 0) {
    validationErrors.push(
      ...extResult.error.issues.map(e => `${e.path.join('.')} - ${e.message}`)
    );
  }

  if (validationErrors.length > 0) {
    const msg = `Invalid DMP Tool extensions: ${validationErrors.join('; ')}`;
    logger.warn({ dmpId }, msg);
    logger.warn({ dmp }, 'Full DMP Tool extensions');
    throw new DMPValidationError(msg);
  }

  return dmp;
}

/**
 * Clean the RDA Common Standard portion of the DMP metadata record
 *
 * @param plan The plan information
 * @param dmp
 * @returns The cleaned DMP metadata record
 */
const cleanRDACommonStandard = (
  plan: LoadPlanInfo,
  dmp: DMPToolDMPType
): DMPToolDMPType => {
  // Make sure some of the required properties have a default value
  if (!dmp.dmp.created) dmp.dmp.created = plan.created;
  if (!dmp.dmp.modified) dmp.dmp.modified = plan.modified;
  if (!dmp.dmp.language) dmp.dmp.language = 'eng';
  if (!dmp.dmp.ethical_issues_exist) dmp.dmp.ethical_issues_exist = 'unknown';

  return dmp;
}

/**
 *
 * Generate a JSON representation for a DMP that confirms to the RDA Common Metadata
 * standard and includes DMP Tool specific extensions to that standard.
 *
 * Some things of note about the JSON representation:
 *   - There are no primitive booleans, booleans are represented as: 'yes',
 *   'no', 'unknown'
 *   - There are no primitive dates, strings formatted as 'YYYY-MM-DD hh:mm:ss:msZ'
 *   are used
 *   - The `provenance` is used to store the ID of the system that created the DMP
 *   - The `privacy` should be used to determine authorization for viewing the
 *   DMP narrative
 *   - The `featured` indicates whether the DMP is featured on the DMP Tool
 *   website's public plans page
 *   - The `registered` indicates whether the DMP is published/registered with DataCite/EZID
 *   - The `tombstoned` indicates that it was published/registered but is now removed
 *
 * @param rdsConnectionParams the connection parameters for the RDS instance
 * @param applicationName the name of the application/service
 * @param domainName the domain name of the application/service website
 * @param planId the ID of the plan to generate the DMP for
 * @param env The environment from EnvironmentEnum (defaults to EnvironmentEnum.DEV)
 * @param includeExtensions whether to include the DMP Tool extensions. Defaults to true.
 * @returns a JSON representation of the DMP. Questions hidden by their display (conditional) logic,
 * and research outputs entered on a hidden question, are left out (see displayLogic.ts for the rules)
 */
export async function planToDMPCommonStandard(
  rdsConnectionParams: ConnectionParams,
  applicationName: string,
  domainName: string,
  env: EnvironmentEnum = EnvironmentEnum.DEV,
  planId: number,
  includeExtensions = true
): Promise<DMPToolDMPType | undefined> {
  if (!rdsConnectionParams || !applicationName || !domainName || !planId) {
    throw new Error('Invalid arguments provided to planToDMPCommonStandard');
  }

  // Fetch the Plan data
  const plan: LoadPlanInfo | undefined = await loadPlanInfo(
    rdsConnectionParams,
    planId
  );
  if (plan === undefined) {
    rdsConnectionParams.logger.error({ planId, applicationName, env }, 'Plan not found');
    throw new DMPValidationError(`Plan not found: ${planId}`);
  }

  if (isNullOrUndefined(plan.title)) {
    rdsConnectionParams.logger.error({ planId, applicationName, env }, 'Plan title not found');
    throw new DMPValidationError(`Plan title not found for plan: ${planId}`);
  }

  if (isNullOrUndefined(plan.dmpId)) {
    rdsConnectionParams.logger.error({ planId, applicationName, env }, 'Plan dmpId not found');
    throw new DMPValidationError(`DMP ID not found for plan: ${planId}`);
  }

  // Get the Project data
  const project: LoadProjectInfo | undefined = await loadProjectInfo(
    rdsConnectionParams,
    plan.projectId
  );
  if (project === undefined || !project.title) {
    rdsConnectionParams.logger.error({ planId, applicationName, env }, 'Project not found');
    throw new DMPValidationError(`Project not found: ${plan.projectId}`);
  }

  // Get all the plan members and determine the primary contact
  const members: LoadMemberInfo[] = plan.id ? await loadMemberInfo(
    rdsConnectionParams,
    plan.id
  ) : [];
  const contact: RDACommonStandardContact = await buildContact(
    rdsConnectionParams,
    env,
    plan,
    members
  );
  if (!contact) {
    rdsConnectionParams.logger.error({ planId, applicationName, env }, 'Could not build primary contact');
    throw new DMPValidationError(
      `Could not establish a primary contact for plan: ${planId}`
    );
  }

  // Determine which questions are hidden by their display logic. They (and any research outputs
  // entered on them) are left out of the DMP
  const hiddenQuestionIds: Set<number> = await loadHiddenQuestionIds(rdsConnectionParams, plan.id);

  // Get all the research output info for the plan.
  const datasets: RDACommonStandardDataset[] | [] = await loadDatasetInfo(
    rdsConnectionParams,
    applicationName,
    project.id,
    plan.id,
    plan.languageId,
    hiddenQuestionIds
  );
  // Get all the funding info for the plan
  const fundings: LoadFundingInfo[] | [] = await loadFundingInfo(
    rdsConnectionParams,
    plan.id
  );
  const alts: RDACommonStandardAlternateIdentifier[] | [] = await loadAlternateIdentifiersInfo(
    rdsConnectionParams,
    plan.id
  );
  const works: RDACommonStandardRelatedWork[] | [] = await loadRelatedWorksInfo(
    rdsConnectionParams,
    plan.id
  );
  const defaultRole: string | undefined = await loadDefaultMemberRole(rdsConnectionParams);

  // If the plan is registered, use the DOI as the identifier, otherwise convert to a URL
  const dmpId = plan.registered
    ? {
      identifier: plan.dmpId,
      type: 'doi'
    }
    : {
      identifier: `https://${domainName}/projects/${project.id}/dmp/${plan.id}`,
      type: 'url'
    };

  // Examine the datasets to determine the status of ethical issues
  // If the datasets array only contains the default/generic dataset (meaning there
  // were no research outputs defined) then the status is `unknown`
  const isDefaultDataset: boolean = datasets.length === 1 && datasets[0].title === 'Generic Dataset';
  const yesFlag: RDACommonStandardDataset | undefined = datasets.find((d: RDACommonStandardDataset) => {
    return d.sensitive_data === 'yes' || d.personal_data === 'yes';
  });
  const noFlag: RDACommonStandardDataset | undefined = datasets.find((d: RDACommonStandardDataset) => {
    return d.sensitive_data === 'no' || d.personal_data === 'no';
  });

  const unknownEthicalState = isDefaultDataset
    || (isNullOrUndefined(yesFlag) && isNullOrUndefined(noFlag));

  // If we just
  const hasEthicalIssues: string = unknownEthicalState
    ? 'unknown'
    : (isNullOrUndefined(yesFlag) ? 'no' : 'yes');

  // Generate the RDA Common Standard DMP metadata record
  const dmp: DMPToolDMPType = {
    dmp: {
      title: plan.title,
      ethical_issues_exist: hasEthicalIssues,
      language: convertFiveCharToThreeChar(plan.languageId),
      created: convertMySQLDateTimeToRFC3339(plan.created),
      modified: convertMySQLDateTimeToRFC3339(plan.modified),
      dmp_id: dmpId,
      contact: contact,
      dataset: datasets,
    },
  };
  const dmpProject: RDACommonStandardProject | undefined = buildProject(
    applicationName,
    plan.id,
    project,
    fundings
  );

  const dmpContributor: RDACommonStandardContributor[] | [] = buildContributors(
    applicationName,
    env,
    plan.id,
    project.id,
    members,
    defaultRole ?? 'other'
  );

  // Add the contributor, project and alternate/related identifier properties if they have values
  if (!isNullOrUndefined(dmpProject)) {
    dmp.dmp.project = [removeNullAndUndefinedFromObject(dmpProject)];
  }
  if (!isNullOrUndefined(dmpContributor)
    && Array.isArray(dmpContributor)
    && dmpContributor.length > 0) {

    dmp.dmp.contributor = removeNullAndUndefinedFromObject(dmpContributor);
  }

  if (!isNullOrUndefined(alts) && Array.isArray(alts) && alts.length > 0) {
    dmp.dmp.alternate_identifier = removeNullAndUndefinedFromObject(alts);
  }
  if (!isNullOrUndefined(works) && Array.isArray(works) && works.length > 0) {
    dmp.dmp.related_identifier = removeNullAndUndefinedFromObject(works);
  }
  const cleaned: DMPToolDMPType = cleanRDACommonStandard(plan, dmp);

  // Generate the DMP Tool extensions to the RDA Common Standard
  const extensions: DMPToolExtensionType | undefined = includeExtensions
    ? await buildDMPToolExtensions(
      rdsConnectionParams,
      applicationName,
      domainName,
      plan,
      project,
      fundings,
      hiddenQuestionIds
    )
    : undefined;

  rdsConnectionParams.logger.debug(
    { applicationName, domainName, planId, env, dmpId: plan.dmpId, funding: dmp?.dmp?.project?.[0]?.funding, extensions },
    'Generated maDMP metadata record'
  );

  // Return the combined DMP metadata record
  return includeExtensions && extensions
    ? {
      dmp: {
        ...validateRDACommonStandard(rdsConnectionParams.logger, cleaned).dmp,
        ...validateDMPToolExtensions(rdsConnectionParams.logger, plan.dmpId, extensions),
      }
    }
    : validateRDACommonStandard(rdsConnectionParams.logger, cleaned);
}
