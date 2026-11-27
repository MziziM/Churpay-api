(function () {
  "use strict";

  const TOKEN_KEY = "churpay.super.token";
  const THEME_KEY = "churpay.admin.theme";
  const LAST_ACTIVITY_KEY = "churpay.super.lastActivityAt";
  const INACTIVITY_TIMEOUT_MS = 30 * 60 * 1000;
  const INACTIVITY_WARNING_BEFORE_MS = 60 * 1000;
  const ACTIVITY_EVENTS = ["pointerdown", "click", "keydown", "touchstart", "input", "wheel"];
  const SYSTEM_THEME_QUERY = "(prefers-color-scheme: dark)";

  const TAB_PATHS = {
    dashboard: "/super/dashboard",
    financial: "/super/financial",
    payouts: "/super/payouts",
    analytics: "/super/analytics",
    churches: "/super/churches",
    projects: "/super/projects",
    formOrganizers: "/super/form-organizers",
    onboarding: "/super/onboarding",
    bookings: "/super/growth-ops",
    jobs: "/super/jobs",
    transactions: "/super/transactions",
    funds: "/super/funds",
    members: "/super/members",
    settings: "/super/settings",
    audit: "/super/audit-logs",
  };

  const TAB_TITLES = {
    dashboard: "Home",
    financial: "Financial",
    payouts: "Payouts",
    analytics: "Analytics",
    churches: "Churches",
    projects: "Projects",
    formOrganizers: "Form Organizers",
    onboarding: "Onboarding",
    bookings: "Growth Ops",
    jobs: "Church Jobs",
    transactions: "Transactions",
    funds: "Funds",
    members: "Members",
    settings: "Settings",
    audit: "Audit Logs",
  };

  const TAB_KICKERS = {
    dashboard: "Super Admin Portal",
    financial: "Advanced Finance",
    payouts: "Paystack Settlements",
    analytics: "Website Analytics",
    churches: "Church Network",
    projects: "Project Reviews",
    formOrganizers: "Public Forms",
    onboarding: "Church Setup",
    bookings: "Growth Ops",
    jobs: "Church Jobs",
    transactions: "Giving & Payments",
    funds: "Funds",
    members: "People & Roles",
    settings: "Platform Setup",
    audit: "Audit Logs",
  };

  const ACCOUNTANT_CONFIGURABLE_TABS = ["dashboard", "transactions", "statements", "funds", "forms", "qr", "members"];
  const ACCOUNTANT_DEFAULT_TABS = ["dashboard", "transactions", "statements"];
  const SUPPORT_TABS = new Set(["churches", "onboarding", "projects", "formOrganizers", "jobs", "payouts", "transactions", "members"]);

  const state = {
    token: "",
    profile: null,
    currentTab: "dashboard",
    selectedChurchId: "",
    selectedChurchDetail: null,
    churchBankDialogChurchId: "",
    churchBankDialogChurchName: "",
    churchBankAccountsDraft: [],
    churchDialogMode: "create",
    churchDialogId: "",
    churches: [],
    churchRows: [],
    memberRows: [],
    memberActionsMemberId: "",
    memberEditMemberId: "",
    memberEditOriginal: null,
    onboardingRows: [],
    selectedOnboardingDetail: null,
    onboardingEditDraft: null,
    paystackBanks: [],
    paystackBanksLoaded: false,
    paystackBanksLoading: false,
    paystackBanksError: "",
    jobsRows: [],
    companyJobsRows: [],
    projects: [],
    formOrganizers: [],
    selectedFormOrganizerId: "",
    selectedFormOrganizerDetail: null,
    selectedProjectId: "",
    selectedOnboardingId: "",
    selectedJobId: "",
    previewObjectUrl: "",
    funds: [],
    legalDocuments: [],
    legalDocEditingKey: "",
    loaded: {
      dashboard: false,
      financial: false,
      payouts: false,
      analytics: false,
      churches: false,
      projects: false,
      formOrganizers: false,
      onboarding: false,
      bookings: false,
      jobs: false,
      transactions: false,
      funds: false,
      members: false,
      settings: false,
      audit: false,
    },
    txFilters: {
      churchId: "",
      fundId: "",
      provider: "",
      status: "",
      search: "",
      from: "",
      to: "",
      limit: 25,
      offset: 0,
    },
    onboardingFilters: {
      status: "",
      search: "",
      limit: 50,
      offset: 0,
    },
    jobsFilters: {
      status: "",
      churchId: "",
      search: "",
      limit: 50,
      offset: 0,
    },
    formOrganizerFilters: {
      status: "",
      search: "",
      limit: 100,
      offset: 0,
    },
    bookingsFilters: {
      status: "",
      search: "",
      limit: 50,
      offset: 0,
    },
  };

  const $ = (id) => document.getElementById(id);
  const $$ = (selector) => Array.from(document.querySelectorAll(selector));

  const el = {
    loadingScreen: $("loadingScreen"),
    toastContainer: $("toastContainer"),
    confirmDialog: $("confirmDialog"),
    confirmTitle: $("confirmTitle"),
    confirmBody: $("confirmBody"),
    confirmCancelBtn: $("confirmCancelBtn"),
    confirmOkBtn: $("confirmOkBtn"),
    promptDialog: $("promptDialog"),
    promptTitle: $("promptTitle"),
    promptBody: $("promptBody"),
    promptDetail: $("promptDetail"),
    promptLabel: $("promptLabel"),
    promptInput: $("promptInput"),
    promptTextarea: $("promptTextarea"),
    promptCancelBtn: $("promptCancelBtn"),
    promptOkBtn: $("promptOkBtn"),
    messageDialog: $("messageDialog"),
    messageTitle: $("messageTitle"),
    messageBody: $("messageBody"),
    messageDetail: $("messageDetail"),
    messageCopyBtn: $("messageCopyBtn"),
    messageOkBtn: $("messageOkBtn"),
    appView: $("appView"),
    navTabs: $("navTabs"),
    onboardingPendingBadge: $("onboardingPendingBadge"),
    pageTitle: $("pageTitle"),
    pageKicker: $("pageKicker"),
    superName: $("superName"),
    superMeta: $("superMeta"),
    superBetaSwitch: $("superBetaSwitch"),
    superSidebarBetaSwitch: $("superSidebarBetaSwitch"),
    superSidebarBetaTitle: $("superSidebarBetaTitle"),
    superSidebarBetaSubtitle: $("superSidebarBetaSubtitle"),
    superPortalVersion: $("superPortalVersion"),
    refreshBtn: $("refreshBtn"),
    logoutBtn: $("logoutBtn"),
    statusInline: $("statusInline"),
    themeToggleBtn: $("themeToggleBtn"),

    sidebar: $("sidebar"),
    sidebarOverlay: $("sidebarOverlay"),
    sidebarToggleBtn: $("sidebarToggleBtn"),
    sidebarCollapseBtn: $("sidebarCollapseBtn"),

    dashChurchSelect: $("dashChurchSelect"),
    dashFromInput: $("dashFromInput"),
    dashToInput: $("dashToInput"),
    applyDashFiltersBtn: $("applyDashFiltersBtn"),
    statTodayTotal: $("statTodayTotal"),
    statWeekTotal: $("statWeekTotal"),
    statMonthTotal: $("statMonthTotal"),
    statTotalProcessed: $("statTotalProcessed"),
    statTotalPayfastFees: $("statTotalPayfastFees"),
    statTotalFeesCollected: $("statTotalFeesCollected"),
    statFeeBreakdownFeesCollected: $("statFeeBreakdownFeesCollected"),
    statTotalSuperadminCut: $("statTotalSuperadminCut"),
    statNetPlatformRevenue: $("statNetPlatformRevenue"),
    statCompanyNetPlatformRevenue: $("statCompanyNetPlatformRevenue"),
    statSubscriptionMonthTotal: $("statSubscriptionMonthTotal"),
    statSubscriptionTotal: $("statSubscriptionTotal"),
    statSubscriptionTransactions: $("statSubscriptionTransactions"),
    statMonthFeeTotal: $("statMonthFeeTotal"),
    statProviderPayoutGross: $("statProviderPayoutGross"),
    statProviderPayoutFees: $("statProviderPayoutFees"),
    statProviderPayoutChurpayFees: $("statProviderPayoutChurpayFees"),
    statProviderPayoutNetPayable: $("statProviderPayoutNetPayable"),
    financialBarChart: $("financialBarChart"),
    statChurches: $("statChurches"),
    statTotalChurches: $("statTotalChurches"),
    statPendingOnboarding: $("statPendingOnboarding"),
    statFunds: $("statFunds"),
    statFailed: $("statFailed"),
    statActiveSubscriptions: $("statActiveSubscriptions"),
    statTrialingSubscriptions: $("statTrialingSubscriptions"),
    statPastDueSubscriptions: $("statPastDueSubscriptions"),
    statProjectedMrr: $("statProjectedMrr"),
    statProjectedArr: $("statProjectedArr"),
    statRenewalsNext30Days: $("statRenewalsNext30Days"),
    dashboardRecentBody: $("dashboardRecentBody"),
    providerPayoutsBody: $("providerPayoutsBody"),
    refreshPayoutsBtn: $("refreshPayoutsBtn"),
    payoutAnomalyStrip: $("payoutAnomalyStrip"),
    payoutSettledTotal: $("payoutSettledTotal"),
    payoutPendingTotal: $("payoutPendingTotal"),
    payoutSuccessCount: $("payoutSuccessCount"),
    payoutFailedCount: $("payoutFailedCount"),
    payoutsMeta: $("payoutsMeta"),
    payoutStatusSelect: $("payoutStatusSelect"),
    payoutChurchSearchInput: $("payoutChurchSearchInput"),
    payoutFromInput: $("payoutFromInput"),
    payoutToInput: $("payoutToInput"),
    payoutAnomaliesOnlyInput: $("payoutAnomaliesOnlyInput"),
    applyPayoutFiltersBtn: $("applyPayoutFiltersBtn"),
    payoutsBody: $("payoutsBody"),
    analyticsMeta: $("analyticsMeta"),
    refreshAnalyticsBtn: $("refreshAnalyticsBtn"),
    analyticsDaysSelect: $("analyticsDaysSelect"),
    analyticsSessionsTotal: $("analyticsSessionsTotal"),
    analyticsPageViewsTotal: $("analyticsPageViewsTotal"),
    analyticsBookingsTotal: $("analyticsBookingsTotal"),
    analyticsContactMessagesTotal: $("analyticsContactMessagesTotal"),
    analyticsTrialsTotal: $("analyticsTrialsTotal"),
    analyticsNewMembersTotal: $("analyticsNewMembersTotal"),
    analyticsTrafficChart: $("analyticsTrafficChart"),
    analyticsPipelineChart: $("analyticsPipelineChart"),
    analyticsTopPagesBody: $("analyticsTopPagesBody"),
    analyticsGrowthBody: $("analyticsGrowthBody"),
    refreshBookingsBtn: $("refreshBookingsBtn"),
    bookingsMeta: $("bookingsMeta"),
    crmLeadsTotal: $("crmLeadsTotal"),
    crmBookedTotal: $("crmBookedTotal"),
    crmPendingOnboardingTotal: $("crmPendingOnboardingTotal"),
    crmGrowthActiveTotal: $("crmGrowthActiveTotal"),
    crmAtRiskTotal: $("crmAtRiskTotal"),
    crmPipelineRowsTotal: $("crmPipelineRowsTotal"),
    crmPipelineMeta: $("crmPipelineMeta"),
    crmPipelineBody: $("crmPipelineBody"),
    crmTrendMeta: $("crmTrendMeta"),
    crmTrendChart: $("crmTrendChart"),
    bookingsStatusSelect: $("bookingsStatusSelect"),
    bookingsSearchInput: $("bookingsSearchInput"),
    bookingsLimitInput: $("bookingsLimitInput"),
    applyBookingsFiltersBtn: $("applyBookingsFiltersBtn"),
    bookingsBody: $("bookingsBody"),

    openCreateChurchBtn: $("openCreateChurchBtn"),
    churchSearchInput: $("churchSearchInput"),
    churchLimitInput: $("churchLimitInput"),
    applyChurchFiltersBtn: $("applyChurchFiltersBtn"),
    churchesMeta: $("churchesMeta"),
    churchesBody: $("churchesBody"),
    churchDetailDialog: $("churchDetailDialog"),
    churchDetailDialogTitle: $("churchDetailDialogTitle"),
    churchDetailsMeta: $("churchDetailsMeta"),
    churchDetailGrowthStatus: $("churchDetailGrowthStatus"),
    churchDetailPlatformFeeTier: $("churchDetailPlatformFeeTier"),
    churchDetailProcessedTotal: $("churchDetailProcessedTotal"),
    churchDetailRecentTxCount: $("churchDetailRecentTxCount"),
    churchDetailStaffCount: $("churchDetailStaffCount"),
    churchDetailFundsCount: $("churchDetailFundsCount"),
    churchDetailLastActivity: $("churchDetailLastActivity"),
    inviteChurchAdminBtn: $("inviteChurchAdminBtn"),
    startChurchGrowthTrialBtn: $("startChurchGrowthTrialBtn"),
    grantChurchAnchorTrialBtn: $("grantChurchAnchorTrialBtn"),
    grantChurchPlusDiscountBtn: $("grantChurchPlusDiscountBtn"),
    markChurchGrowthPastDueBtn: $("markChurchGrowthPastDueBtn"),
    cancelChurchGrowthBtn: $("cancelChurchGrowthBtn"),
    churchGrowthActionMeta: $("churchGrowthActionMeta"),
    churchComplianceStatus: $("churchComplianceStatus"),
    churchComplianceChecklist: $("churchComplianceChecklist"),
    churchComplianceRiskList: $("churchComplianceRiskList"),
    churchComplianceMeta: $("churchComplianceMeta"),
    pauseChurchSettlementBtn: $("pauseChurchSettlementBtn"),
    pauseNoticeChurchBtn: $("pauseNoticeChurchBtn"),
    reviewChurchBankAccountsBtn: $("reviewChurchBankAccountsBtn"),
    churchDetailFundsBody: $("churchDetailFundsBody"),
    churchDetailAdminsBody: $("churchDetailAdminsBody"),
    churchDetailTransactionsBody: $("churchDetailTransactionsBody"),
    editChurchDetailsBtn: $("editChurchDetailsBtn"),
    churchBankAccountsMeta: $("churchBankAccountsMeta"),
    churchPaystackSummary: $("churchPaystackSummary"),
    churchBankAccountsBody: $("churchBankAccountsBody"),
    editChurchBankAccountsBtn: $("editChurchBankAccountsBtn"),
    connectChurchPaystackBtn: $("connectChurchPaystackBtn"),
    churchAccountantAccessSection: $("churchAccountantAccessSection"),
    churchAccTabDashboard: $("churchAccTabDashboard"),
    churchAccTabTransactions: $("churchAccTabTransactions"),
    churchAccTabStatements: $("churchAccTabStatements"),
    churchAccTabFunds: $("churchAccTabFunds"),
    churchAccTabForms: $("churchAccTabForms"),
    churchAccTabQr: $("churchAccTabQr"),
    churchAccTabMembers: $("churchAccTabMembers"),
    saveChurchAccountantAccessBtn: $("saveChurchAccountantAccessBtn"),
    churchAccountantAccessMeta: $("churchAccountantAccessMeta"),

    projectStatusSelect: $("projectStatusSelect"),
    projectChurchSelect: $("projectChurchSelect"),
    projectSearchInput: $("projectSearchInput"),
    applyProjectFiltersBtn: $("applyProjectFiltersBtn"),
    projectsMeta: $("projectsMeta"),
    projectsBody: $("projectsBody"),
    projectReviewDialog: $("projectReviewDialog"),
    projectReviewForm: $("projectReviewForm"),
    projectReviewTitle: $("projectReviewTitle"),
    projectReviewMeta: $("projectReviewMeta"),
    projectReviewLockNotice: $("projectReviewLockNotice"),
    projectReviewGallery: $("projectReviewGallery"),
    projectReviewChurch: $("projectReviewChurch"),
    projectReviewFund: $("projectReviewFund"),
    projectReviewTarget: $("projectReviewTarget"),
    projectReviewRaised: $("projectReviewRaised"),
    projectReviewVisibility: $("projectReviewVisibility"),
    projectReviewStatus: $("projectReviewStatus"),
    projectReviewSummary: $("projectReviewSummary"),
    projectReviewStory: $("projectReviewStory"),
    projectReviewComment: $("projectReviewComment"),
    projectCriteriaPictures: $("projectCriteriaPictures"),
    projectCriteriaDetails: $("projectCriteriaDetails"),
    projectCriteriaTarget: $("projectCriteriaTarget"),
    projectCriteriaFund: $("projectCriteriaFund"),
    projectCriteriaPublicFit: $("projectCriteriaPublicFit"),
    projectReviewRejectBtn: $("projectReviewRejectBtn"),
    projectReviewArchiveBtn: $("projectReviewArchiveBtn"),
    projectReviewApproveBtn: $("projectReviewApproveBtn"),

    formOrganizerStatusSelect: $("formOrganizerStatusSelect"),
    formOrganizerSearchInput: $("formOrganizerSearchInput"),
    formOrganizerLimitInput: $("formOrganizerLimitInput"),
    applyFormOrganizerFiltersBtn: $("applyFormOrganizerFiltersBtn"),
    formOrganizersMeta: $("formOrganizersMeta"),
    formOrganizersBody: $("formOrganizersBody"),
    formOrganizerDetailTitle: $("formOrganizerDetailTitle"),
    formOrganizerDetailMeta: $("formOrganizerDetailMeta"),
    formOrganizerPublicLink: $("formOrganizerPublicLink"),
    formOrganizerStatusBadge: $("formOrganizerStatusBadge"),
    formOrganizerPayoutBadge: $("formOrganizerPayoutBadge"),
    formOrganizerRiskBadge: $("formOrganizerRiskBadge"),
    formOrganizerContactSummary: $("formOrganizerContactSummary"),
    formOrganizerBankSummary: $("formOrganizerBankSummary"),
    formOrganizerActivitySummary: $("formOrganizerActivitySummary"),
    formOrganizerRiskSelect: $("formOrganizerRiskSelect"),
    formOrganizerPayoutSelect: $("formOrganizerPayoutSelect"),
    formOrganizerVerificationNotes: $("formOrganizerVerificationNotes"),
    formOrganizerRequiredControls: $("formOrganizerRequiredControls"),
    saveFormOrganizerReviewBtn: $("saveFormOrganizerReviewBtn"),
    approveFormOrganizerBtn: $("approveFormOrganizerBtn"),
    pauseFormOrganizerBtn: $("pauseFormOrganizerBtn"),
    rejectFormOrganizerBtn: $("rejectFormOrganizerBtn"),
    formOrganizerFormsBody: $("formOrganizerFormsBody"),
    formOrganizerSubmissionsBody: $("formOrganizerSubmissionsBody"),
    formOrganizerAuditBody: $("formOrganizerAuditBody"),

    onboardingStatusSelect: $("onboardingStatusSelect"),
    onboardingSearchInput: $("onboardingSearchInput"),
    onboardingLimitInput: $("onboardingLimitInput"),
    applyOnboardingFiltersBtn: $("applyOnboardingFiltersBtn"),
    onboardingMeta: $("onboardingMeta"),
    onboardingBody: $("onboardingBody"),
    onboardingDetailsMeta: $("onboardingDetailsMeta"),
    onboardingDetailsChurch: $("onboardingDetailsChurch"),
    onboardingDetailsAdmin: $("onboardingDetailsAdmin"),
    onboardingDownloadCipcBtn: $("onboardingDownloadCipcBtn"),
    onboardingDownloadRepresentativeIdBtn: $("onboardingDownloadRepresentativeIdBtn"),
    onboardingDownloadProofOfAddressBtn: $("onboardingDownloadProofOfAddressBtn"),
    onboardingDownloadRepresentativeAuthorizationBtn: $("onboardingDownloadRepresentativeAuthorizationBtn"),
    onboardingDownloadBankBtn: $("onboardingDownloadBankBtn"),
    onboardingEditBtn: $("onboardingEditBtn"),
    onboardingReplaceCipcBtn: $("onboardingReplaceCipcBtn"),
    onboardingReplaceRepresentativeIdBtn: $("onboardingReplaceRepresentativeIdBtn"),
    onboardingReplaceProofOfAddressBtn: $("onboardingReplaceProofOfAddressBtn"),
    onboardingReplaceRepresentativeAuthorizationBtn: $("onboardingReplaceRepresentativeAuthorizationBtn"),
    onboardingReplaceBankBtn: $("onboardingReplaceBankBtn"),
    onboardingConfirmBankProofBtn: $("onboardingConfirmBankProofBtn"),
    onboardingApproveBtn: $("onboardingApproveBtn"),
    onboardingRejectBtn: $("onboardingRejectBtn"),
    onboardingPauseChurchBtn: $("onboardingPauseChurchBtn"),
    onboardingDeleteBtn: $("onboardingDeleteBtn"),
    onboardingActionMeta: $("onboardingActionMeta"),
    onboardingReviewNoteInput: $("onboardingReviewNoteInput"),
    onboardingAnchorTrialField: $("onboardingAnchorTrialField"),
    onboardingAnchorTrialInput: $("onboardingAnchorTrialInput"),
    onboardingDetailDialog: $("onboardingDetailDialog"),
    onboardingDetailDialogTitle: $("onboardingDetailDialogTitle"),
    documentPreviewDialog: $("documentPreviewDialog"),
    documentPreviewTitle: $("documentPreviewTitle"),
    documentPreviewMeta: $("documentPreviewMeta"),
    documentPreviewContainer: $("documentPreviewContainer"),
    documentPreviewOpenNewTab: $("documentPreviewOpenNewTab"),
    documentPreviewDownloadLink: $("documentPreviewDownloadLink"),

    openCreateJobBtn: $("openCreateJobBtn"),
    jobsStatusSelect: $("jobsStatusSelect"),
    jobsChurchSelect: $("jobsChurchSelect"),
    jobsSearchInput: $("jobsSearchInput"),
    jobsLimitInput: $("jobsLimitInput"),
    applyJobsFiltersBtn: $("applyJobsFiltersBtn"),
    jobsMeta: $("jobsMeta"),
    jobsBody: $("jobsBody"),
    companyJobsMeta: $("companyJobsMeta"),
    companyJobsBody: $("companyJobsBody"),
    jobForm: $("jobForm"),
    jobFormHeading: $("jobFormHeading"),
    jobIdInput: $("jobIdInput"),
    jobTitleInput: $("jobTitleInput"),
    jobChurchSelect: $("jobChurchSelect"),
    jobStatusSelect: $("jobStatusSelect"),
    jobEmploymentTypeSelect: $("jobEmploymentTypeSelect"),
    jobLocationInput: $("jobLocationInput"),
    jobDepartmentInput: $("jobDepartmentInput"),
    jobSummaryInput: $("jobSummaryInput"),
    jobDescriptionInput: $("jobDescriptionInput"),
    jobRequirementsInput: $("jobRequirementsInput"),
    jobApplicationUrlInput: $("jobApplicationUrlInput"),
    jobApplicationEmailInput: $("jobApplicationEmailInput"),
    jobExpiresAtInput: $("jobExpiresAtInput"),
    saveJobBtn: $("saveJobBtn"),
    resetJobFormBtn: $("resetJobFormBtn"),
    deleteJobBtn: $("deleteJobBtn"),
    jobFormMeta: $("jobFormMeta"),

    churchDialog: $("churchDialog"),
    churchDialogForm: $("churchDialogForm"),
    churchDialogTitle: $("churchDialogTitle"),
    churchDialogMeta: $("churchDialogMeta"),
    churchDialogName: $("churchDialogName"),
    churchDialogJoinCode: $("churchDialogJoinCode"),
    churchDialogLogoPreviewImg: $("churchDialogLogoPreviewImg"),
    churchDialogLogoPreviewFallback: $("churchDialogLogoPreviewFallback"),
    churchDialogLogoFile: $("churchDialogLogoFile"),
    churchDialogLogoUrl: $("churchDialogLogoUrl"),
    churchDialogPlatformFeeTier: $("churchDialogPlatformFeeTier"),
    churchDialogMessagingTier: $("churchDialogMessagingTier"),
    churchDialogMessagingAllowanceOverride: $("churchDialogMessagingAllowanceOverride"),
    churchDialogAddressLine1: $("churchDialogAddressLine1"),
    churchDialogAddressLine2: $("churchDialogAddressLine2"),
    churchDialogCity: $("churchDialogCity"),
    churchDialogProvince: $("churchDialogProvince"),
    churchDialogPostalCode: $("churchDialogPostalCode"),
    churchDialogCountry: $("churchDialogCountry"),
    churchDialogContactName: $("churchDialogContactName"),
    churchDialogContactPhone: $("churchDialogContactPhone"),
    churchDialogContactEmail: $("churchDialogContactEmail"),
    churchDialogPastorFullName: $("churchDialogPastorFullName"),
    churchDialogPastorPhone: $("churchDialogPastorPhone"),
    churchDialogPastorEmail: $("churchDialogPastorEmail"),
    churchDialogActive: $("churchDialogActive"),
    churchDialogModuleChurchLife: $("churchDialogModuleChurchLife"),
    churchDialogModuleComms: $("churchDialogModuleComms"),
    churchDialogModuleVolunteers: $("churchDialogModuleVolunteers"),
    churchDialogModuleProjects: $("churchDialogModuleProjects"),
    churchDialogModulePayroll: $("churchDialogModulePayroll"),
    churchDialogClassicCutoverNudge: $("churchDialogClassicCutoverNudge"),
    churchDialogSaveBtn: $("churchDialogSaveBtn"),

    adminInviteDialog: $("adminInviteDialog"),
    adminInviteDialogForm: $("adminInviteDialogForm"),
    adminInviteFullName: $("adminInviteFullName"),
    adminInvitePhone: $("adminInvitePhone"),
    adminInviteEmail: $("adminInviteEmail"),
    adminInviteSaveBtn: $("adminInviteSaveBtn"),
    adminInviteResult: $("adminInviteResult"),

    churchBankDialog: $("churchBankDialog"),
    churchBankDialogForm: $("churchBankDialogForm"),
    churchBankDialogTitle: $("churchBankDialogTitle"),
    churchBankDialogMeta: $("churchBankDialogMeta"),
    churchBankAccountsList: $("churchBankAccountsList"),
    churchBankAddAccountBtn: $("churchBankAddAccountBtn"),
    churchBankSaveBtn: $("churchBankSaveBtn"),

    onboardingEditDialog: $("onboardingEditDialog"),
    onboardingEditDialogForm: $("onboardingEditDialogForm"),
    onboardingEditDialogTitle: $("onboardingEditDialogTitle"),
    onboardingEditDialogMeta: $("onboardingEditDialogMeta"),
    onboardingEditChurchName: $("onboardingEditChurchName"),
    onboardingEditJoinCode: $("onboardingEditJoinCode"),
    onboardingEditChurchAddressLine1: $("onboardingEditChurchAddressLine1"),
    onboardingEditChurchAddressLine2: $("onboardingEditChurchAddressLine2"),
    onboardingEditChurchCity: $("onboardingEditChurchCity"),
    onboardingEditChurchProvince: $("onboardingEditChurchProvince"),
    onboardingEditChurchPostalCode: $("onboardingEditChurchPostalCode"),
    onboardingEditChurchCountry: $("onboardingEditChurchCountry"),
    onboardingEditChurchContactName: $("onboardingEditChurchContactName"),
    onboardingEditChurchContactPhone: $("onboardingEditChurchContactPhone"),
    onboardingEditChurchContactEmail: $("onboardingEditChurchContactEmail"),
    onboardingEditPastorFullName: $("onboardingEditPastorFullName"),
    onboardingEditPastorPhone: $("onboardingEditPastorPhone"),
    onboardingEditPastorEmail: $("onboardingEditPastorEmail"),
    onboardingEditAdminName: $("onboardingEditAdminName"),
    onboardingEditAdminPhone: $("onboardingEditAdminPhone"),
    onboardingEditAdminEmail: $("onboardingEditAdminEmail"),
    onboardingEditRepresentativeAuthorityType: $("onboardingEditRepresentativeAuthorityType"),
    onboardingEditRepresentativeAuthorityConfirmed: $("onboardingEditRepresentativeAuthorityConfirmed"),
    onboardingBankAccountsList: $("onboardingBankAccountsList"),
    onboardingAddBankAccountBtn: $("onboardingAddBankAccountBtn"),
    onboardingEditSaveBtn: $("onboardingEditSaveBtn"),

    txChurchSelect: $("txChurchSelect"),
    txFundSelect: $("txFundSelect"),
    txProviderSelect: $("txProviderSelect"),
    txStatusSelect: $("txStatusSelect"),
    txSearchInput: $("txSearchInput"),
    txFromInput: $("txFromInput"),
    txToInput: $("txToInput"),
    txLimitInput: $("txLimitInput"),
    applyTxFiltersBtn: $("applyTxFiltersBtn"),
    exportTxBtn: $("exportTxBtn"),
    txMeta: $("txMeta"),
    transactionsBody: $("transactionsBody"),

    fundChurchSelect: $("fundChurchSelect"),
    fundSearchInput: $("fundSearchInput"),
    applyFundFiltersBtn: $("applyFundFiltersBtn"),
    fundsBody: $("fundsBody"),

    qrDialog: $("qrDialog"),
    qrChurchName: $("qrChurchName"),
    qrFundName: $("qrFundName"),
    qrPayload: $("qrPayload"),
    qrDeepLink: $("qrDeepLink"),
    qrWebLink: $("qrWebLink"),
    copyQrPayloadBtn: $("copyQrPayloadBtn"),
    copyQrWebBtn: $("copyQrWebBtn"),

    memberSearchInput: $("memberSearchInput"),
    memberRoleSelect: $("memberRoleSelect"),
    memberChurchSelect: $("memberChurchSelect"),
    applyMemberFiltersBtn: $("applyMemberFiltersBtn"),
    membersBody: $("membersBody"),
    memberActionsDialog: $("memberActionsDialog"),
    memberActionsTitle: $("memberActionsTitle"),
    memberActionsMeta: $("memberActionsMeta"),
    memberActionsRoleBadge: $("memberActionsRoleBadge"),
    memberActionsEditBtn: $("memberActionsEditBtn"),
    memberActionsRoleBtn: $("memberActionsRoleBtn"),
    memberActionsDobBtn: $("memberActionsDobBtn"),
    memberActionsResetBtn: $("memberActionsResetBtn"),
    memberActionsDeleteBtn: $("memberActionsDeleteBtn"),
    memberRoleDialog: $("memberRoleDialog"),
    memberRoleDialogForm: $("memberRoleDialogForm"),
    memberRoleDialogTitle: $("memberRoleDialogTitle"),
    memberRoleDialogMeta: $("memberRoleDialogMeta"),
    memberRoleDialogSelect: $("memberRoleDialogSelect"),
    memberRoleDialogSaveBtn: $("memberRoleDialogSaveBtn"),
    memberDobDialog: $("memberDobDialog"),
    memberDobDialogForm: $("memberDobDialogForm"),
    memberDobDialogTitle: $("memberDobDialogTitle"),
    memberDobDialogMeta: $("memberDobDialogMeta"),
    memberDobDialogInput: $("memberDobDialogInput"),
    memberDobDialogSaveBtn: $("memberDobDialogSaveBtn"),
    memberDobDialogClearBtn: $("memberDobDialogClearBtn"),
    memberEditDialog: $("memberEditDialog"),
    memberEditDialogForm: $("memberEditDialogForm"),
    memberEditDialogTitle: $("memberEditDialogTitle"),
    memberEditDialogMeta: $("memberEditDialogMeta"),
    memberEditRoleChip: $("memberEditRoleChip"),
    memberEditFullName: $("memberEditFullName"),
    memberEditPhone: $("memberEditPhone"),
    memberEditEmail: $("memberEditEmail"),
    memberEditChurchJoinCode: $("memberEditChurchJoinCode"),
    memberEditRoleReadOnly: $("memberEditRoleReadOnly"),
    memberEditClearChurchBtn: $("memberEditClearChurchBtn"),
    memberEditSaveBtn: $("memberEditSaveBtn"),

    settingsEnvironment: $("settingsEnvironment"),
    settingsWebhook: $("settingsWebhook"),
    settingsRateLimits: $("settingsRateLimits"),
    settingsMaintenance: $("settingsMaintenance"),
    settingsMaintenanceStatus: $("settingsMaintenanceStatus"),
    settingsLegalDocsCount: $("settingsLegalDocsCount"),
    settingsPlatformTiersGrid: $("settingsPlatformTiersGrid"),
    legalDocsMeta: $("legalDocsMeta"),
    legalDocsBody: $("legalDocsBody"),
    legalDocDialog: $("legalDocDialog"),
    legalDocDialogForm: $("legalDocDialogForm"),
    legalDocDialogTitle: $("legalDocDialogTitle"),
    legalDocDialogMeta: $("legalDocDialogMeta"),
    legalDocKeyInput: $("legalDocKeyInput"),
    legalDocTitleInput: $("legalDocTitleInput"),
    legalDocBodyInput: $("legalDocBodyInput"),
    legalDocDialogSaveBtn: $("legalDocDialogSaveBtn"),

    auditBody: $("auditBody"),
  };

  let inactivityTimerId = 0;
  let inactivityWarningTimerId = 0;
  let inactivityWatchdogId = 0;
  let inactivityListening = false;
  let lastActivityAt = Date.now();
  const systemThemeMedia = window.matchMedia ? window.matchMedia(SYSTEM_THEME_QUERY) : null;
  let systemThemeListening = false;

  function readSharedLastActivity() {
    const raw = Number(window.localStorage.getItem(LAST_ACTIVITY_KEY) || 0);
    if (!Number.isFinite(raw) || raw <= 0) return lastActivityAt;
    return Math.max(lastActivityAt, raw);
  }

  function writeSharedLastActivity(timestamp) {
    const ts = Number(timestamp || Date.now());
    lastActivityAt = ts;
    try {
      window.localStorage.setItem(LAST_ACTIVITY_KEY, String(ts));
    } catch (_err) {
      // Ignore storage write issues; local timer still works.
    }
  }

  function parseJsonSafe(text) {
    try {
      return text ? JSON.parse(text) : null;
    } catch (_err) {
      return null;
    }
  }

  function escapeHtml(value) {
    return String(value == null ? "" : value)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/\"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function formatMoney(value) {
    const n = Number(value || 0);
    if (!Number.isFinite(n)) return "R 0.00";
    return `R ${n.toFixed(2)}`;
  }

  function transactionFundLabel(tx) {
    const source = String(tx?.paymentSource || "").trim().toUpperCase();
    if (source === "EVENT_TICKET") return "Tickets";
    return tx?.fundName || tx?.fundCode || "-";
  }

  function formatCount(value) {
    const n = Number(value || 0);
    if (!Number.isFinite(n)) return "0";
    return new Intl.NumberFormat("en-ZA", { maximumFractionDigits: 0 }).format(n);
  }

  function formatDate(value) {
    if (!value) return "-";
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return String(value);
    return d.toLocaleString();
  }

  function formatDateOfBirth(value) {
    if (!value) return "-";
    const raw = String(value).trim();
    if (!raw) return "-";
    const match = raw.match(/^(\d{4}-\d{2}-\d{2})/);
    if (match) return match[1];
    const d = new Date(raw);
    if (Number.isNaN(d.getTime())) return raw;
    return d.toISOString().slice(0, 10);
  }

  function formatInactiveFor(secondsValue) {
    const seconds = Number(secondsValue || 0);
    if (!Number.isFinite(seconds) || seconds <= 0) return "Active now";

    const days = seconds / 86400;
    if (days < 1) return "<1 day";
    if (days < 30) return `${Math.floor(days)} day${Math.floor(days) === 1 ? "" : "s"}`;

    const months = days / 30.4375;
    if (months < 12) return `${Math.floor(months)} month${Math.floor(months) === 1 ? "" : "s"}`;

    const years = days / 365.25;
    if (years < 10) return `${years.toFixed(1)} years`;
    return `${Math.floor(years)} years`;
  }

  function inactivityBadgeClass(secondsValue) {
    const seconds = Number(secondsValue || 0);
    if (!Number.isFinite(seconds) || seconds <= 0) return "active";
    const days = seconds / 86400;
    if (days < 365) return "pending";
    return "inactive";
  }

  function formatBytes(value) {
    const bytes = Number(value || 0);
    if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
    if (bytes < 1024) return `${bytes} B`;
    const kb = bytes / 1024;
    if (kb < 1024) return `${kb.toFixed(1)} KB`;
    const mb = kb / 1024;
    if (mb < 1024) return `${mb.toFixed(1)} MB`;
    const gb = mb / 1024;
    return `${gb.toFixed(2)} GB`;
  }

  function ensurePrimaryAccount(accounts) {
    const list = Array.isArray(accounts) ? accounts : [];
    const primaryCount = list.reduce((acc, row) => acc + (row && row.isPrimary ? 1 : 0), 0);
    if (primaryCount === 1) return list;
    if (!list.length) return list;
    // Ensure exactly 1 primary.
    return list.map((row, idx) => ({ ...row, isPrimary: idx === 0 }));
  }

  function cloneBankAccounts(accounts) {
    const list = Array.isArray(accounts) ? accounts : [];
    return ensurePrimaryAccount(
      list.map((row) => ({
        bankName: String(row?.bankName || ""),
        accountName: String(row?.accountName || ""),
        accountNumber: String(row?.accountNumber || ""),
        branchCode: String(row?.branchCode || ""),
        accountType: String(row?.accountType || ""),
        isPrimary: !!row?.isPrimary,
        id: String(row?.id || ""),
        verificationStatus: String(row?.verificationStatus || "pending"),
        verificationProvider: String(row?.verificationProvider || ""),
        verifiedAccountName: String(row?.verifiedAccountName || ""),
        verifiedBankCode: String(row?.verifiedBankCode || ""),
        verifiedAt: row?.verifiedAt || null,
        verificationError: String(row?.verificationError || ""),
      }))
    );
  }

  async function loadPaystackBanksOnce() {
    if (state.paystackBanksLoaded || state.paystackBanksLoading) return state.paystackBanks;
    state.paystackBanksLoading = true;
    state.paystackBanksError = "";
    try {
      const data = await apiRequest("/api/super/paystack/banks");
      state.paystackBanks = Array.isArray(data?.banks) ? data.banks : [];
      state.paystackBanksLoaded = true;
    } catch (err) {
      state.paystackBanks = [];
      state.paystackBanksError = err?.message || "Paystack banks are not available.";
    } finally {
      state.paystackBanksLoading = false;
    }
    return state.paystackBanks;
  }

  function findPaystackBankForAccount(account) {
    const banks = Array.isArray(state.paystackBanks) ? state.paystackBanks : [];
    const branchCode = String(account?.branchCode || "").trim();
    const bankName = String(account?.bankName || "").trim().toLowerCase();
    return (
      banks.find((bank) => String(bank?.code || "").trim() === branchCode) ||
      banks.find((bank) => String(bank?.longCode || "").trim() === branchCode) ||
      banks.find((bank) => String(bank?.name || "").trim().toLowerCase() === bankName) ||
      null
    );
  }

  function applySelectedBankToAccountList(accounts, select) {
    if (!Array.isArray(accounts) || !(select instanceof HTMLSelectElement)) return false;
    const idx = Number(select.getAttribute("data-bank-index"));
    if (!Number.isFinite(idx) || idx < 0 || !accounts[idx]) return false;
    const selectedOption = select.selectedOptions?.[0] || null;
    const bankCode = String(select.value || "").trim();
    const bankName = String(selectedOption?.dataset?.name || selectedOption?.textContent || "").trim();
    accounts[idx] = {
      ...accounts[idx],
      bankName: bankName || accounts[idx].bankName || "",
      branchCode: bankCode,
      verificationStatus: "pending",
      verifiedAccountName: "",
      verifiedBankCode: "",
      verifiedAt: null,
      verificationError: "",
    };
    return true;
  }

  function renderBankAccountsEditor(container, accounts, options = {}) {
    if (!container) return;
    const list = Array.isArray(accounts) ? accounts : [];
    const primaryGroup = String(options.primaryGroup || "primaryBankAccount");
    const allowRemove = list.length > 1;
    const fragment = document.createDocumentFragment();

    const createField = ({ label, field, value = "", placeholder = "", type = "text", inputMode = "", required = false }) => {
      const wrapper = document.createElement("label");
      wrapper.className = "field";
      const labelNode = document.createElement("span");
      labelNode.textContent = label;
      const input = document.createElement("input");
      input.type = type;
      input.value = String(value || "");
      input.setAttribute("data-bank-field", field);
      input.setAttribute("data-bank-index", String(idxForField));
      if (placeholder) input.placeholder = placeholder;
      if (inputMode) input.setAttribute("inputmode", inputMode);
      if (required) input.required = true;
      wrapper.append(labelNode, input);
      return wrapper;
    };

    const createBankSelectField = (acct) => {
      const banks = Array.isArray(state.paystackBanks) ? state.paystackBanks : [];
      if (!banks.length) {
        const fallback = createField({
          label: "Bank name",
          field: "bankName",
          value: acct?.bankName || "",
          placeholder: state.paystackBanksError || "e.g. Capitec",
          required: true,
        });
        return fallback;
      }

      const selectedBank = findPaystackBankForAccount(acct);
      const wrapper = document.createElement("label");
      wrapper.className = "field";
      const labelNode = document.createElement("span");
      labelNode.textContent = "Bank";
      const select = document.createElement("select");
      select.setAttribute("data-bank-action", "bank-select");
      select.setAttribute("data-bank-index", String(idxForField));
      select.required = true;

      const emptyOption = document.createElement("option");
      emptyOption.value = "";
      emptyOption.textContent = state.paystackBanksLoading ? "Loading banks..." : "Select bank";
      select.appendChild(emptyOption);

      banks.forEach((bank) => {
        const option = document.createElement("option");
        option.value = String(bank?.code || "");
        option.textContent = String(bank?.name || bank?.code || "Bank");
        option.dataset.name = String(bank?.name || "");
        option.dataset.longCode = String(bank?.longCode || "");
        if (selectedBank && String(selectedBank.code || "") === option.value) option.selected = true;
        select.appendChild(option);
      });

      const existingCode = String(acct?.branchCode || "").trim();
      if (existingCode && !selectedBank) {
        const customOption = document.createElement("option");
        customOption.value = existingCode;
        customOption.textContent = `${acct?.bankName || "Saved bank"} (${existingCode})`;
        customOption.dataset.name = String(acct?.bankName || "");
        customOption.selected = true;
        select.appendChild(customOption);
      }

      wrapper.append(labelNode, select);
      return wrapper;
    };

    let idxForField = 0;
    list.forEach((acct, idx) => {
      idxForField = idx;
      const card = document.createElement("div");
      card.className = "card";
      card.style.padding = "14px";
      card.style.boxShadow = "none";

      const head = document.createElement("div");
      head.className = "card-head";
      head.style.gap = "10px";
      head.style.alignItems = "center";
      head.style.justifyContent = "space-between";

      const headLeft = document.createElement("div");
      headLeft.style.display = "flex";
      headLeft.style.alignItems = "center";
      headLeft.style.gap = "10px";

      const title = document.createElement("h4");
      title.style.margin = "0";
      title.textContent = `Account ${idx + 1}`;
      headLeft.appendChild(title);

      if (acct?.isPrimary) {
        const badge = document.createElement("span");
        badge.className = "badge active";
        badge.textContent = "Primary";
        headLeft.appendChild(badge);
      }

      head.appendChild(headLeft);

      if (allowRemove) {
        const removeBtn = document.createElement("button");
        removeBtn.type = "button";
        removeBtn.className = "btn danger ghost";
        removeBtn.setAttribute("data-bank-action", "remove");
        removeBtn.setAttribute("data-bank-index", String(idx));
        removeBtn.textContent = "Remove";
        head.appendChild(removeBtn);
      }

      const formGrid = document.createElement("div");
      formGrid.className = "form-grid";
      formGrid.append(
        createBankSelectField(acct),
        createField({
          label: "Account name",
          field: "accountName",
          value: acct?.accountName || "",
          placeholder: "Account holder name",
          required: true,
        }),
        createField({
          label: "Account number",
          field: "accountNumber",
          value: acct?.accountNumber || "",
          placeholder: "Digits only",
          inputMode: "numeric",
          required: true,
        }),
        createField({
          label: "Provider bank code",
          field: "branchCode",
          value: acct?.branchCode || "",
          placeholder: "Auto-filled from bank",
          inputMode: "numeric",
        }),
        createField({
          label: "Account type (optional)",
          field: "accountType",
          value: acct?.accountType || "",
          placeholder: "Cheque / Savings",
        }),
        (() => {
          const wrapper = document.createElement("label");
          wrapper.className = "field field-checkbox";
          const input = document.createElement("input");
          input.type = "radio";
          input.name = primaryGroup;
          input.checked = acct?.isPrimary === true;
          input.setAttribute("data-bank-action", "primary");
          input.setAttribute("data-bank-index", String(idx));
          const text = document.createElement("span");
          text.textContent = "Primary";
          wrapper.append(input, text);
          return wrapper;
        })()
      );

      const verification = document.createElement("p");
      verification.className = "meta-line bank-verification-line";
      const status = String(acct?.verificationStatus || "pending").replace(/_/g, " ");
      verification.textContent = acct?.verifiedAccountName
        ? `Verification: ${status} · bank returned ${acct.verifiedAccountName}`
        : acct?.verificationError
          ? `Verification: ${status} · ${acct.verificationError}`
          : `Verification: ${status}`;

      card.append(head, formGrid);
      card.appendChild(verification);
      if (options.verifySaved && acct?.id) {
        const verifyWrap = document.createElement("div");
        verifyWrap.className = "form-actions compact";
        const verifyBtn = document.createElement("button");
        verifyBtn.type = "button";
        verifyBtn.className = "btn ghost";
        verifyBtn.setAttribute("data-bank-action", "verify-saved-editor");
        verifyBtn.setAttribute("data-bank-id", String(acct.id || ""));
        verifyBtn.textContent = acct?.verificationStatus === "verified" ? "Re-verify account" : "Verify account";
        verifyWrap.appendChild(verifyBtn);
        card.appendChild(verifyWrap);
      }
      fragment.appendChild(card);
    });

    container.replaceChildren(fragment);
  }

  function fileToPayload(file, { label = "Document", maxBytes = 10 * 1024 * 1024 } = {}) {
    return new Promise((resolve, reject) => {
      if (!(file instanceof File) || !file.size) return reject(new Error(`Missing required ${label.toLowerCase()}`));
      if (file.size > maxBytes) {
        return reject(new Error(`${label} must be ${(maxBytes / (1024 * 1024)).toFixed(0)}MB or smaller`));
      }

      const reader = new FileReader();
      reader.onload = () => {
        const dataUrl = typeof reader.result === "string" ? reader.result : "";
        const match = dataUrl.match(/^data:([^;]+);base64,(.+)$/i);
        if (!match) return reject(new Error("Invalid document encoding"));
        return resolve({
          filename: file.name,
          mimeType: match[1],
          base64: match[2],
        });
      };
      reader.onerror = () => reject(new Error("Could not read selected file"));
      reader.readAsDataURL(file);
    });
  }

  function imageFileToDataUrl(file, { label = "Logo", maxBytes = 768 * 1024 } = {}) {
    return new Promise((resolve, reject) => {
      if (!(file instanceof File) || !file.size) return reject(new Error(`Missing required ${label.toLowerCase()}`));
      if (!String(file.type || "").toLowerCase().startsWith("image/")) {
        return reject(new Error(`${label} must be an image file`));
      }
      if (file.size > maxBytes) {
        return reject(new Error(`${label} must be ${(maxBytes / 1024).toFixed(0)}KB or smaller`));
      }

      const reader = new FileReader();
      reader.onload = () => {
        const dataUrl = typeof reader.result === "string" ? reader.result : "";
        if (!dataUrl.startsWith("data:image/")) return reject(new Error("Invalid image encoding"));
        resolve(dataUrl);
      };
      reader.onerror = () => reject(new Error(`Could not read selected ${label.toLowerCase()}`));
      reader.readAsDataURL(file);
    });
  }

  function renderChurchDialogLogoPreview(src) {
    const logoSrc = String(src || "").trim();
    if (!el.churchDialogLogoPreviewImg || !el.churchDialogLogoPreviewFallback) return;
    if (logoSrc) {
      el.churchDialogLogoPreviewImg.src = logoSrc;
      el.churchDialogLogoPreviewImg.classList.remove("hidden");
      el.churchDialogLogoPreviewFallback.classList.add("hidden");
      return;
    }
    el.churchDialogLogoPreviewImg.removeAttribute("src");
    el.churchDialogLogoPreviewImg.classList.add("hidden");
    el.churchDialogLogoPreviewFallback.classList.remove("hidden");
  }

  function platformTierAllowsChurchLife(tier) {
    return ["GROWTH", "CHURCH_PLUS"].includes(String(tier || "STARTER").trim().toUpperCase());
  }

  function platformTierAllowsPayroll(tier) {
    return ["GROWTH", "CHURCH_PLUS"].includes(String(tier || "STARTER").trim().toUpperCase());
  }

  function syncChurchDialogTierFeatureLocks() {
    const platformFeeTier = String(el.churchDialogPlatformFeeTier?.value || "STARTER").trim().toUpperCase();
    const allowsChurchLife = platformTierAllowsChurchLife(platformFeeTier);
    const allowsPayroll = platformTierAllowsPayroll(platformFeeTier);
    if (el.churchDialogModuleChurchLife) {
      el.churchDialogModuleChurchLife.disabled = !allowsChurchLife;
      el.churchDialogModuleChurchLife.title = allowsChurchLife ? "" : "Church Life starts from Growth.";
      if (!allowsChurchLife) el.churchDialogModuleChurchLife.checked = false;
    }
    if (el.churchDialogModulePayroll) {
      el.churchDialogModulePayroll.disabled = !allowsPayroll;
      el.churchDialogModulePayroll.title = allowsPayroll ? "" : "Payroll starts from Growth.";
      if (!allowsPayroll) el.churchDialogModulePayroll.checked = false;
    }
  }

  function formatPayerDisplay(row) {
    const paymentSource = String(row?.paymentSource || "DIRECT_APP").toUpperCase();
    const payerType = String(row?.payerType || "member").toLowerCase();
    const payer = row?.memberName || row?.memberPhone || row?.memberEmail || "-";
    const beneficiary = row?.onBehalfOfMemberName || row?.onBehalfOfMemberPhone || row?.onBehalfOfMemberEmail || "-";
    if (paymentSource === "SHARE_LINK" || payerType === "on_behalf") {
      return `Paid for ${beneficiary} (payer: ${payer})`;
    }
    if (payerType === "visitor") return `Visitor: ${payer}`;
    return payer;
  }

  function normalizeAccountantTabs(value) {
    const list = Array.isArray(value) ? value : [];
    const out = [];
    const seen = new Set();

    for (const raw of list) {
      const key = String(raw || "").trim().toLowerCase();
      if (!key) continue;
      if (!ACCOUNTANT_CONFIGURABLE_TABS.includes(key)) continue;
      if (seen.has(key)) continue;
      seen.add(key);
      out.push(key);
    }

    return out;
  }

  function setChurchAccountantTabsInUi(value) {
    const normalized = normalizeAccountantTabs(value);
    const effective = normalized.length ? normalized : ACCOUNTANT_DEFAULT_TABS.slice();
    const enabled = new Set(effective);

    if (el.churchAccTabDashboard) el.churchAccTabDashboard.checked = enabled.has("dashboard");
    if (el.churchAccTabTransactions) el.churchAccTabTransactions.checked = enabled.has("transactions");
    if (el.churchAccTabStatements) el.churchAccTabStatements.checked = enabled.has("statements");
    if (el.churchAccTabFunds) el.churchAccTabFunds.checked = enabled.has("funds");
    if (el.churchAccTabForms) el.churchAccTabForms.checked = enabled.has("forms");
    if (el.churchAccTabQr) el.churchAccTabQr.checked = enabled.has("qr");
    if (el.churchAccTabMembers) el.churchAccTabMembers.checked = enabled.has("members");
  }

  function readChurchAccountantTabsFromUi() {
    const chosen = [];
    if (el.churchAccTabDashboard?.checked) chosen.push("dashboard");
    if (el.churchAccTabTransactions?.checked) chosen.push("transactions");
    if (el.churchAccTabStatements?.checked) chosen.push("statements");
    if (el.churchAccTabFunds?.checked) chosen.push("funds");
    if (el.churchAccTabForms?.checked) chosen.push("forms");
    if (el.churchAccTabQr?.checked) chosen.push("qr");
    if (el.churchAccTabMembers?.checked) chosen.push("members");
    return normalizeAccountantTabs(chosen);
  }

  function buildQuery(params) {
    const sp = new URLSearchParams();
    Object.keys(params || {}).forEach((k) => {
      const v = params[k];
      if (v === "" || v === null || typeof v === "undefined") return;
      sp.set(k, String(v));
    });
    const qs = sp.toString();
    return qs ? `?${qs}` : "";
  }

  function formatShortDate(value) {
    if (!value) return "-";
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return String(value);
    return date.toLocaleDateString(undefined, { month: "short", day: "numeric" });
  }

  function renderInlineChart(container, rows, series, emptyMessage) {
    if (!container) return;
    const list = Array.isArray(rows) ? rows : [];
    const visibleRows = list.slice(-14);
    const visibleSeries = Array.isArray(series) ? series : [];
    if (!visibleRows.length) {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = emptyMessage || "No chart data yet.";
      container.replaceChildren(empty);
      return;
    }

    const maxValue = Math.max(
      1,
      ...visibleRows.flatMap((row) =>
        visibleSeries.map((item) => Number(row?.[item.key] || 0))
      )
    );

    const ns = "http://www.w3.org/2000/svg";
    const width = 760;
    const height = 300;
    const pad = { top: 28, right: 28, bottom: 48, left: 54 };
    const innerWidth = width - pad.left - pad.right;
    const innerHeight = height - pad.top - pad.bottom;
    const xFor = (index) => pad.left + (visibleRows.length === 1 ? innerWidth / 2 : (index / (visibleRows.length - 1)) * innerWidth);
    const yFor = (value) => pad.top + innerHeight - (Number(value || 0) / maxValue) * innerHeight;
    const svg = document.createElementNS(ns, "svg");
    svg.setAttribute("class", "analytics-chart-svg");
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    svg.setAttribute("role", "img");
    svg.setAttribute("aria-label", "Analytics trend graph");

    for (let i = 0; i <= 4; i += 1) {
      const y = pad.top + (i / 4) * innerHeight;
      const value = Math.round(maxValue - (i / 4) * maxValue);
      const grid = document.createElementNS(ns, "line");
      grid.setAttribute("x1", String(pad.left));
      grid.setAttribute("x2", String(width - pad.right));
      grid.setAttribute("y1", String(y));
      grid.setAttribute("y2", String(y));
      grid.setAttribute("class", "analytics-chart-gridline");
      svg.appendChild(grid);

      const label = document.createElementNS(ns, "text");
      label.setAttribute("x", String(pad.left - 12));
      label.setAttribute("y", String(y + 4));
      label.setAttribute("class", "analytics-chart-axis analytics-chart-axis-y");
      label.textContent = String(value);
      svg.appendChild(label);
    }

    visibleRows.forEach((row, index) => {
      if (index % Math.ceil(visibleRows.length / 7) !== 0 && index !== visibleRows.length - 1) return;
      const label = document.createElementNS(ns, "text");
      label.setAttribute("x", String(xFor(index)));
      label.setAttribute("y", String(height - 16));
      label.setAttribute("class", "analytics-chart-axis analytics-chart-axis-x");
      label.textContent = formatShortDate(row?.date);
      svg.appendChild(label);
    });

    visibleSeries.forEach((item) => {
      const points = visibleRows
        .map((row, index) => `${xFor(index).toFixed(2)},${yFor(row?.[item.key]).toFixed(2)}`)
        .join(" ");
      const line = document.createElementNS(ns, "polyline");
      line.setAttribute("points", points);
      line.setAttribute("class", "analytics-chart-line");
      line.setAttribute("stroke", item.color || "var(--primary)");
      svg.appendChild(line);

      visibleRows.forEach((row, index) => {
        const value = Number(row?.[item.key] || 0);
        if (!value && visibleRows.length > 8) return;
        const dot = document.createElementNS(ns, "circle");
        dot.setAttribute("cx", String(xFor(index)));
        dot.setAttribute("cy", String(yFor(value)));
        dot.setAttribute("r", "4");
        dot.setAttribute("class", "analytics-chart-point");
        dot.setAttribute("fill", item.color || "var(--primary)");
        const title = document.createElementNS(ns, "title");
        title.textContent = `${item.label}: ${value} on ${formatShortDate(row?.date)}`;
        dot.appendChild(title);
        svg.appendChild(dot);
      });
    });

    const legend = document.createElement("div");
    legend.className = "analytics-chart-legend";
    visibleSeries.forEach((item) => {
      const entry = document.createElement("span");
      entry.className = "analytics-chart-legend-item";
      const dot = document.createElement("span");
      dot.className = "analytics-chart-legend-dot";
      dot.style.background = item.color || "var(--primary)";
      const label = document.createElement("span");
      label.textContent = item.label;
      entry.append(dot, label);
      legend.appendChild(entry);
    });

    const chart = document.createElement("div");
    chart.className = "analytics-chart";
    chart.append(svg, legend);
    container.replaceChildren(chart);
  }

  function renderFinancialBarChart(summary = {}) {
    if (!el.financialBarChart) return;
    const rows = [
      { label: "Growth paid", value: Number(summary.subscriptionTotal || 0), tone: "primary" },
      { label: "ChurPay fees", value: Number(summary.totalFeesCollected || 0), tone: "teal" },
      { label: "Provider fees", value: Number(summary.providerPayoutFees || 0), tone: "muted" },
      { label: "Net to churches", value: Number(summary.providerPayoutNetPayable || 0), tone: "success" },
    ];
    const max = Math.max(1, ...rows.map((row) => Math.abs(row.value || 0)));
    const fragment = document.createDocumentFragment();
    rows.forEach((row) => {
      const item = document.createElement("div");
      item.className = `super-financial-bar-row ${row.tone}`;

      const label = document.createElement("span");
      label.className = "super-financial-bar-label";
      label.textContent = row.label;

      const track = document.createElement("span");
      track.className = "super-financial-bar-track";
      const fill = document.createElement("span");
      fill.className = "super-financial-bar-fill";
      fill.style.width = `${Math.max(6, Math.round((Math.abs(row.value || 0) / max) * 100))}%`;
      track.appendChild(fill);

      const value = document.createElement("strong");
      value.className = "super-financial-bar-value";
      value.textContent = formatMoney(row.value);

      item.append(label, track, value);
      fragment.appendChild(item);
    });
    el.financialBarChart.replaceChildren(fragment);
  }

  function showLoading(show) {
    if (!el.loadingScreen) return;
    if (show) {
      el.loadingScreen.classList.remove("hidden");
      el.loadingScreen.style.opacity = "1";
      return;
    }
    el.loadingScreen.style.opacity = "0";
    window.setTimeout(() => el.loadingScreen.classList.add("hidden"), 180);
  }

  function showInlineStatus(message, kind = "info") {
    if (!message) {
      el.statusInline.className = "status-inline hidden";
      el.statusInline.textContent = "";
      return;
    }
    el.statusInline.className = `status-inline ${kind}`;
    el.statusInline.textContent = message;
  }

  function clearInactivityTimer() {
    if (!inactivityTimerId) return;
    window.clearTimeout(inactivityTimerId);
    inactivityTimerId = 0;
  }

  function clearInactivityWarningTimer() {
    if (!inactivityWarningTimerId) return;
    window.clearTimeout(inactivityWarningTimerId);
    inactivityWarningTimerId = 0;
  }

  function clearInactivityWatchdog() {
    if (!inactivityWatchdogId) return;
    window.clearInterval(inactivityWatchdogId);
    inactivityWatchdogId = 0;
  }

  function stopInactivityWatch() {
    clearInactivityTimer();
    clearInactivityWarningTimer();
    clearInactivityWatchdog();
    if (!inactivityListening) return;
    ACTIVITY_EVENTS.forEach((eventName) => {
      window.removeEventListener(eventName, onUserActivity);
    });
    document.removeEventListener("visibilitychange", onVisibilityChange);
    window.removeEventListener("focus", onUserActivity);
    window.removeEventListener("storage", onStorageActivity);
    inactivityListening = false;
  }

  function scheduleInactivityTimer() {
    clearInactivityTimer();
    clearInactivityWarningTimer();
    if (!state.token) return;
    const elapsed = Date.now() - readSharedLastActivity();
    const remaining = Math.max(0, INACTIVITY_TIMEOUT_MS - elapsed);
    if (remaining <= 0) {
      performLogout("You were logged out after 15 minutes of inactivity.");
      return;
    }

    const warningDelay = remaining - INACTIVITY_WARNING_BEFORE_MS;
    if (warningDelay > 0) {
      inactivityWarningTimerId = window.setTimeout(() => {
        if (!state.token) return;
        if (document.hidden) return;
        const active = document.activeElement;
        const tag = active ? String(active.tagName || "").toLowerCase() : "";
        const midForm =
          tag === "input" ||
          tag === "textarea" ||
          tag === "select" ||
          !!(active && active.isContentEditable) ||
          !!document.querySelector("dialog[open]");
        if (!midForm) return;

        void confirmAction({
          title: "Stay signed in?",
          body: "You’ve been inactive. Stay signed in?",
          okLabel: "Stay signed in",
          okVariant: "primary",
        }).then((keep) => {
          if (keep) {
            onUserActivity();
            return;
          }
          performLogout("You were logged out after 15 minutes of inactivity.");
        });
      }, warningDelay);
    }

    inactivityTimerId = window.setTimeout(() => {
      performLogout("You were logged out after 15 minutes of inactivity.");
    }, remaining);
  }

  function onUserActivity() {
    if (!state.token) return;
    writeSharedLastActivity(Date.now());
    scheduleInactivityTimer();
  }

  function onStorageActivity(event) {
    if (!event) return;
    if (event.key === THEME_KEY) {
      applyTheme(event.newValue || "system");
      return;
    }
    if (!state.token) return;
    if (event.key === TOKEN_KEY && !event.newValue) {
      performLogout("You were signed out in another tab.");
      return;
    }
    if (event.key !== LAST_ACTIVITY_KEY) return;
    const shared = Number(event.newValue || 0);
    if (Number.isFinite(shared) && shared > 0) {
      lastActivityAt = Math.max(lastActivityAt, shared);
      scheduleInactivityTimer();
    }
  }

  function onVisibilityChange() {
    if (!state.token) return;
    if (document.hidden) {
      clearInactivityTimer();
      clearInactivityWarningTimer();
      return;
    }
    const elapsed = Date.now() - lastActivityAt;
    if (elapsed >= INACTIVITY_TIMEOUT_MS) {
      performLogout("You were logged out after 15 minutes of inactivity.");
      return;
    }
    scheduleInactivityTimer();
  }

  function startInactivityWatch() {
    if (!state.token) return;
    writeSharedLastActivity(Date.now());
    if (!inactivityListening) {
      ACTIVITY_EVENTS.forEach((eventName) => {
        window.addEventListener(eventName, onUserActivity, { passive: true });
      });
      document.addEventListener("visibilitychange", onVisibilityChange);
      window.addEventListener("focus", onUserActivity, { passive: true });
      window.addEventListener("storage", onStorageActivity);
      inactivityListening = true;
    }
    scheduleInactivityTimer();
    clearInactivityWatchdog();
    inactivityWatchdogId = window.setInterval(() => {
      if (!state.token) return;
      const elapsed = Date.now() - readSharedLastActivity();
      if (elapsed >= INACTIVITY_TIMEOUT_MS) {
        performLogout("You were logged out after 15 minutes of inactivity.");
      }
    }, 5000);
  }

  function performLogout(reason = "", redirect = "/super/login/") {
    stopInactivityWatch();
    // signing out ends this sign-in on the server too, not only in this browser
    try { if (state.token) fetch("/api/auth/logout", { method: "POST", headers: { Authorization: "Bearer " + state.token }, keepalive: true }).catch(function () {}); } catch (_err) {}
    state.token = "";
    window.localStorage.removeItem(TOKEN_KEY);
    if (reason) {
      toast(reason, "info", 4200);
      window.setTimeout(() => window.location.assign(redirect), 200);
      return;
    }
    window.location.assign(redirect);
  }

  function toast(message, type = "info", timeout = 3000) {
    if (!message || !el.toastContainer) return;
    const node = document.createElement("div");
    node.className = `toast ${type}`;
    node.textContent = message;
    el.toastContainer.appendChild(node);
    window.setTimeout(() => {
      node.style.opacity = "0";
      node.style.transform = "translateY(-6px)";
      window.setTimeout(() => node.remove(), 180);
    }, timeout);
  }

  const SIDEBAR_COLLAPSED_KEY = "churpay.super.sidebarCollapsed";

  function setSidebarOpen(open) {
    if (!el.appView) return;
    el.appView.classList.toggle("sidebar-open", !!open);
    if (el.sidebarToggleBtn) {
      el.sidebarToggleBtn.setAttribute("aria-expanded", open ? "true" : "false");
    }
  }

  function setSidebarCollapsed(collapsed) {
    if (!el.appView) return;
    const next = !!collapsed;
    el.appView.classList.toggle("sidebar-collapsed", next);
    if (el.sidebarCollapseBtn) {
      el.sidebarCollapseBtn.setAttribute("aria-pressed", next ? "true" : "false");
      el.sidebarCollapseBtn.setAttribute("aria-label", next ? "Expand sidebar" : "Collapse sidebar");
      el.sidebarCollapseBtn.title = next ? "Expand sidebar" : "Collapse sidebar";
    }
    try {
      window.localStorage.setItem(SIDEBAR_COLLAPSED_KEY, next ? "1" : "0");
    } catch (err) {
      // Preference persistence is optional; the layout still works without storage.
    }
  }

  function restoreSidebarCollapsed() {
    try {
      setSidebarCollapsed(window.localStorage.getItem(SIDEBAR_COLLAPSED_KEY) === "1");
    } catch (err) {
      setSidebarCollapsed(false);
    }
  }

  function normalizeThemePreference(theme) {
    return "light";
  }

  function systemTheme() {
    return "light";
  }

  function resolveTheme(themePreference) {
    return normalizeThemePreference(themePreference);
  }

  function currentThemePreference() {
    return normalizeThemePreference(window.localStorage.getItem(THEME_KEY) || "light");
  }

  function renderThemeToggleLabel(preference, resolvedTheme) {
    if (!el.themeToggleBtn) return;
    el.themeToggleBtn.classList.add("hidden");
    el.themeToggleBtn.setAttribute("hidden", "");
  }

  function applyTheme(themePreference) {
    document.documentElement.setAttribute("data-theme", "light");
    window.localStorage.setItem(THEME_KEY, "light");
    renderThemeToggleLabel("light", "light");
  }

  function startSystemThemeSync() {
    applyTheme("light");
  }

  function currentTheme() {
    return "light";
  }

  function installLogoFallback() {
    const images = Array.from(document.querySelectorAll("img"));
    images.forEach((img) => {
      const src = img.getAttribute("src") || "";
      if (!src.includes("/assets/brand/")) return;
      const fallback = [
        src,
        "/assets/brand/churpay-brandheader-light.png?v=20260510header1",
        "/assets/brand/churpay-logo-light.png?v=20260509finalpng1",
        "/assets/brand/churpay-logo.png?v=20260509finalpng1",
        "/assets/brand/churpay-mark.png?v=20260509finalpng1",
        "/favicon.png",
      ];
      const list = Array.from(new Set(fallback));
      let index = 0;
      img.addEventListener("error", () => {
        index += 1;
        if (index < list.length) {
          img.src = list[index];
          return;
        }
        img.style.visibility = "hidden";
      });
    });
  }

  function parseContentDispositionFilename(headerValue) {
    const raw = String(headerValue || "");
    const match = raw.match(/filename\*=UTF-8''([^;]+)|filename=\"?([^\";]+)\"?/i);
    const encoded = match && (match[1] || match[2]);
    if (!encoded) return "export.csv";
    try {
      return decodeURIComponent(encoded);
    } catch (_err) {
      return encoded;
    }
  }

  function revokePreviewObjectUrl() {
    if (!state.previewObjectUrl) return;
    try {
      URL.revokeObjectURL(state.previewObjectUrl);
    } catch (_err) {
      // ignore
    }
    state.previewObjectUrl = "";
  }

  function closeDocumentPreviewDialog() {
    revokePreviewObjectUrl();
    if (el.documentPreviewContainer) el.documentPreviewContainer.replaceChildren();
    if (el.documentPreviewMeta) el.documentPreviewMeta.textContent = "";
    if (el.documentPreviewOpenNewTab) el.documentPreviewOpenNewTab.removeAttribute("href");
    if (el.documentPreviewDownloadLink) el.documentPreviewDownloadLink.removeAttribute("href");
  }

  function pathToTab(pathname) {
    const path = pathname || "/super/";
    const clean = path.replace(/\/+$/, "") || "/super";
    if (clean === "/super" || clean === "/super/dashboard") return { tab: "dashboard", churchId: "" };
    if (clean === "/super/financial") return { tab: "financial", churchId: "" };
    if (clean === "/super/analytics" || clean === "/super/revenue") return { tab: "analytics", churchId: "" };
    if (clean === "/super/churches") return { tab: "churches", churchId: "" };
    if (clean.startsWith("/super/churches/")) {
      const churchId = decodeURIComponent(clean.split("/super/churches/")[1] || "").trim();
      return { tab: "churches", churchId };
    }
    if (clean === "/super/projects") return { tab: "projects", churchId: "" };
    if (clean === "/super/form-organizers") return { tab: "formOrganizers", churchId: "" };
    if (clean === "/super/onboarding") return { tab: "onboarding", churchId: "" };
    if (clean === "/super/growth-ops") return { tab: "bookings", churchId: "" };
    if (clean === "/super/jobs") return { tab: "jobs", churchId: "" };
    if (clean === "/super/transactions") return { tab: "transactions", churchId: "" };
    if (clean === "/super/funds") return { tab: "funds", churchId: "" };
    if (clean === "/super/members") return { tab: "members", churchId: "" };
    if (clean === "/super/settings") return { tab: "settings", churchId: "" };
    if (clean === "/super/audit-logs") return { tab: "audit", churchId: "" };
    return { tab: "dashboard", churchId: "" };
  }

  function tabToPath(tab, churchId) {
    if (tab === "churches" && churchId) return `/super/churches/${encodeURIComponent(churchId)}`;
    return TAB_PATHS[tab] || "/super/dashboard";
  }

  async function apiRequest(path, options = {}) {
    const headers = Object.assign({}, options.headers || {});
    if (state.token) headers.Authorization = `Bearer ${state.token}`;

    let body;
    if (typeof options.body !== "undefined") {
      headers["Content-Type"] = "application/json";
      body = JSON.stringify(options.body);
    }

    const response = await fetch(path, {
      method: options.method || "GET",
      headers,
      body,
    });

    if (options.raw) {
      if (!response.ok) {
        const text = await response.text();
        const json = parseJsonSafe(text);
        const msg = (json && (json.error || json.message)) || `HTTP ${response.status}`;
        const err = new Error(msg);
        err.status = response.status;
        throw err;
      }
      return response;
    }

    const text = await response.text();
    const json = parseJsonSafe(text);

    if (!response.ok) {
      const msg = (json && (json.error || json.message)) || `HTTP ${response.status}`;
      const err = new Error(msg);
      err.status = response.status;
      err.payload = json || text;
      throw err;
    }

    return json;
  }

  function hasBlockingDialogOpen(dialogEl) {
    return Array.from(document.querySelectorAll("dialog[open]")).some((node) => node !== dialogEl);
  }

  function confirmActionOverlay({ title, body, okLabel = "Confirm", okVariant = "danger" }) {
    if (typeof document === "undefined" || !document.body) {
      return Promise.resolve(window.confirm(body || title || "Are you sure?"));
    }

    return new Promise((resolve) => {
      const overlay = document.createElement("div");
      overlay.setAttribute("role", "dialog");
      overlay.setAttribute("aria-modal", "true");
      overlay.style.position = "fixed";
      overlay.style.inset = "0";
      overlay.style.zIndex = "2147483000";
      overlay.style.display = "grid";
      overlay.style.placeItems = "center";
      overlay.style.padding = "18px";
      overlay.style.background = "rgba(0, 0, 0, 0.48)";
      overlay.style.backdropFilter = "blur(3px)";

      const card = document.createElement("div");
      card.className = "confirm-card dialog-form";
      card.style.width = "min(560px, calc(100vw - 28px))";
      card.style.maxHeight = "calc(100vh - 36px)";
      card.style.overflow = "auto";

      const head = document.createElement("div");
      head.className = "dialog-head";
      const heading = document.createElement("h3");
      heading.textContent = title || "Confirm action";
      const copy = document.createElement("p");
      copy.className = "confirm-copy";
      copy.textContent = body || "Are you sure?";
      head.append(heading, copy);

      const foot = document.createElement("div");
      foot.className = "dialog-foot";
      const cancelBtn = document.createElement("button");
      cancelBtn.type = "button";
      cancelBtn.className = "btn ghost";
      cancelBtn.textContent = "Cancel";
      const okBtn = document.createElement("button");
      okBtn.type = "button";
      okBtn.className = `btn ${okVariant === "primary" ? "primary" : "danger"}`;
      okBtn.textContent = okLabel || "Confirm";
      foot.append(cancelBtn, okBtn);
      card.append(head, foot);
      overlay.appendChild(card);

      const cleanup = (accepted) => {
        document.removeEventListener("keydown", onKeyDown);
        overlay.remove();
        resolve(accepted);
      };
      const onKeyDown = (event) => {
        if (event.key === "Escape") cleanup(false);
      };

      cancelBtn.addEventListener("click", () => cleanup(false), { once: true });
      okBtn.addEventListener("click", () => cleanup(true), { once: true });
      document.addEventListener("keydown", onKeyDown);
      document.body.appendChild(overlay);
      window.setTimeout(() => okBtn.focus(), 0);
    });
  }

  async function confirmAction({ title, body, okLabel = "Confirm", okVariant = "danger" }) {
    if (!el.confirmDialog || typeof el.confirmDialog.showModal !== "function" || hasBlockingDialogOpen(el.confirmDialog)) {
      return confirmActionOverlay({ title, body, okLabel, okVariant });
    }

    return new Promise((resolve) => {
      el.confirmTitle.textContent = title || "Confirm action";
      el.confirmBody.textContent = body || "Are you sure?";
      el.confirmOkBtn.textContent = okLabel || "Confirm";
      el.confirmOkBtn.className = `btn ${okVariant === "primary" ? "primary" : "danger"}`;

      const onClose = () => {
        const accepted = el.confirmDialog.returnValue === "ok";
        el.confirmDialog.removeEventListener("close", onClose);
        resolve(accepted);
      };

      el.confirmDialog.addEventListener("close", onClose);
      el.confirmDialog.showModal();
    });
  }

  async function promptAction({
    title,
    body,
    label = "Value",
    detail = "",
    placeholder = "",
    value = "",
    okLabel = "Submit",
    cancelLabel = "Cancel",
    okVariant = "primary",
    inputType = "text",
    multiline = null,
  }) {
    if (!el.promptDialog || typeof el.promptDialog.showModal !== "function" || hasBlockingDialogOpen(el.promptDialog)) {
      const typed = window.prompt(body || title || "Enter value", value == null ? "" : String(value));
      return typed === null ? null : String(typed);
    }

    return new Promise((resolve) => {
      const promptNeedsMultiline =
        multiline === true ||
        inputType === "textarea" ||
        /message|body|details|description|note|reason|summary/i.test(`${title || ""} ${label || ""}`);
      const activeInput = promptNeedsMultiline && el.promptTextarea ? el.promptTextarea : el.promptInput;
      const inactiveInput = activeInput === el.promptInput ? el.promptTextarea : el.promptInput;
      el.promptTitle.textContent = title || "Enter details";
      el.promptBody.textContent = body || "Please enter a value.";
      if (el.promptDetail) {
        const extra = String(detail || "").trim();
        el.promptDetail.textContent = extra;
        el.promptDetail.classList.toggle("hidden", !extra);
      }
      el.promptLabel.textContent = label || "Value";
      if (activeInput === el.promptInput) {
        el.promptInput.type = inputType || "text";
      }
      activeInput.placeholder = placeholder || "";
      activeInput.value = value == null ? "" : String(value);
      activeInput.classList.remove("hidden");
      if (inactiveInput) {
        inactiveInput.value = "";
        inactiveInput.classList.add("hidden");
      }
      el.promptCancelBtn.textContent = cancelLabel || "Cancel";
      el.promptOkBtn.textContent = okLabel || "Submit";
      el.promptOkBtn.className = `btn ${okVariant === "danger" ? "danger" : "primary"}`;

      const onEnter = (event) => {
        if (event.key !== "Enter") return;
        event.preventDefault();
        el.promptOkBtn.click();
      };

      const onClose = () => {
        const accepted = el.promptDialog.returnValue === "ok";
        const typed = accepted ? String(activeInput.value || "") : null;
        if (activeInput === el.promptInput) {
          el.promptInput.removeEventListener("keydown", onEnter);
        }
        el.promptDialog.removeEventListener("close", onClose);
        resolve(typed);
      };

      if (activeInput === el.promptInput) {
        el.promptInput.addEventListener("keydown", onEnter);
      }
      el.promptDialog.addEventListener("close", onClose);
      el.promptDialog.showModal();
      window.setTimeout(() => activeInput.focus(), 20);
    });
  }

  function createSuperFormField(field, values) {
    const label = document.createElement("label");
    label.className = `field${field.wide ? " field-wide" : ""}`;
    const caption = document.createElement("span");
    caption.textContent = `${field.label || field.name || "Value"}${field.required ? " *" : ""}`;
    label.appendChild(caption);

    let control;
    if (field.type === "select") {
      control = document.createElement("select");
      (field.options || []).forEach((option) => {
        const opt = document.createElement("option");
        if (Array.isArray(option)) {
          opt.value = String(option[0] || "");
          opt.textContent = String(option[1] || option[0] || "");
        } else {
          opt.value = String(option?.value || "");
          opt.textContent = String(option?.label || option?.value || "");
        }
        control.appendChild(opt);
      });
    } else if (field.type === "textarea") {
      control = document.createElement("textarea");
      control.rows = field.rows || 4;
    } else {
      control = document.createElement("input");
      control.type = field.inputType || "text";
      if (field.inputMode) control.inputMode = field.inputMode;
    }

    control.name = field.name || "";
    control.placeholder = field.placeholder || "";
    control.value = values[field.name] == null ? "" : String(values[field.name]);
    if (field.required) control.required = true;
    label.appendChild(control);
    if (field.help) {
      const help = document.createElement("small");
      help.className = "finance-entry-field-help";
      help.textContent = field.help;
      label.appendChild(help);
    }
    return { label, control, field };
  }

  function promptFormAction({ title, body, fields, values = {}, okLabel = "Save", mode = "Super admin" } = {}) {
    if (typeof HTMLDialogElement === "undefined" || Array.from(document.querySelectorAll("dialog[open]")).some(Boolean)) {
      toast("Close the open form first.", "error");
      return Promise.resolve(null);
    }

    return new Promise((resolve) => {
      const dialog = document.createElement("dialog");
      dialog.className = "confirm-dialog confirm-dialog-wide portal-form-dialog finance-entry-dialog";
      dialog.setAttribute("aria-labelledby", "superFormActionTitle");

      const form = document.createElement("form");
      form.className = "confirm-card dialog-form portal-form-card finance-entry-card";
      form.noValidate = true;

      const head = document.createElement("div");
      head.className = "dialog-head portal-form-head finance-entry-head";
      const copy = document.createElement("div");
      const kicker = document.createElement("p");
      kicker.className = "meta-line";
      kicker.textContent = mode;
      const heading = document.createElement("h3");
      heading.id = "superFormActionTitle";
      heading.textContent = title || "Edit";
      const message = document.createElement("p");
      message.className = "confirm-copy";
      message.textContent = body || "Complete the form and save.";
      copy.append(kicker, heading, message);
      head.appendChild(copy);

      const bodyNode = document.createElement("div");
      bodyNode.className = "dialog-body portal-form-body finance-entry-body";
      const grid = document.createElement("div");
      grid.className = "finance-entry-grid";
      const controls = (fields || []).map((field) => createSuperFormField(field, values));
      controls.forEach(({ label }) => grid.appendChild(label));
      bodyNode.appendChild(grid);

      const foot = document.createElement("menu");
      foot.className = "dialog-foot portal-form-foot finance-entry-foot";
      const cancel = document.createElement("button");
      cancel.type = "button";
      cancel.className = "btn ghost";
      cancel.textContent = "Cancel";
      const save = document.createElement("button");
      save.type = "submit";
      save.className = "btn primary";
      save.textContent = okLabel || "Save";
      foot.append(cancel, save);

      form.append(head, bodyNode, foot);
      dialog.appendChild(form);
      document.body.appendChild(dialog);

      let settled = false;
      const done = (value) => {
        if (settled) return;
        settled = true;
        dialog.removeEventListener("close", onClose);
        if (dialog.open) dialog.close();
        dialog.remove();
        resolve(value);
      };
      const onClose = () => done(null);
      dialog.addEventListener("close", onClose);
      cancel.addEventListener("click", () => done(null));
      form.addEventListener("submit", (event) => {
        event.preventDefault();
        const payload = {};
        let firstInvalid = null;
        controls.forEach(({ control, field }) => {
          const value = String(control.value || "").trim();
          payload[field.name] = value;
          const invalid = !!field.required && !value;
          control.closest(".field")?.classList.toggle("is-invalid", invalid);
          control.setAttribute("aria-invalid", invalid ? "true" : "false");
          if (invalid && !firstInvalid) firstInvalid = control;
        });
        if (firstInvalid) {
          toast("Please complete the required fields.", "error");
          firstInvalid.focus();
          return;
        }
        done(payload);
      });

      dialog.showModal();
      window.setTimeout(() => controls[0]?.control?.focus(), 20);
    });
  }

  async function showMessageAction({ title, body, detail = "", okLabel = "Done", copyValue = "" }) {
    const summary = String(body || "").trim();
    const extra = String(detail || "").trim();
    const copyText = String(copyValue || extra || "").trim();

    if (!el.messageDialog || typeof el.messageDialog.showModal !== "function" || hasBlockingDialogOpen(el.messageDialog)) {
      window.alert([summary || title || "Done.", extra].filter(Boolean).join("\n\n"));
      return;
    }

    return new Promise((resolve) => {
      el.messageTitle.textContent = title || "Message";
      el.messageBody.textContent = summary || "Done.";
      el.messageDetail.textContent = extra;
      el.messageDetail.classList.toggle("hidden", !extra);
      el.messageOkBtn.textContent = okLabel || "Done";
      el.messageCopyBtn.classList.toggle("hidden", !copyText);

      const onCopy = async () => {
        if (!copyText) return;
        try {
          await navigator.clipboard.writeText(copyText);
          toast("Copied to clipboard.", "success");
        } catch (_err) {
          toast("Could not copy right now.", "error");
        }
      };

      const onClose = () => {
        el.messageCopyBtn.removeEventListener("click", onCopy);
        el.messageDialog.removeEventListener("close", onClose);
        resolve();
      };

      el.messageCopyBtn.addEventListener("click", onCopy);
      el.messageDialog.addEventListener("close", onClose);
      el.messageDialog.showModal();
    });
  }

  async function safeSuperOptionalRead(read, fallback) {
    try {
      return await read();
    } catch (err) {
      const statusCode = Number(err?.status || 0);
      if (statusCode === 503) {
        return Object.assign({}, fallback || {}, {
          unavailable: true,
          error: err?.message || "Unavailable right now.",
        });
      }
      throw err;
    }
  }

  function renderSkeletonRows(tbody, cols, rows = 4) {
    if (!tbody) return;
    const colCount = Math.max(1, Number(cols || 1));
    const rowCount = Math.max(1, Number(rows || 1));
    const fragment = document.createDocumentFragment();
    for (let i = 0; i < rowCount; i += 1) {
      const tr = document.createElement("tr");
      tr.className = "skeleton-row";
      for (let j = 0; j < colCount; j += 1) {
        const td = document.createElement("td");
        td.textContent = "\u00a0";
        tr.appendChild(td);
      }
      fragment.appendChild(tr);
    }
    tbody.replaceChildren(fragment);
  }

  function renderEmpty(tbody, cols, message) {
    if (!tbody) return;
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = Number(cols || 1);
    const div = document.createElement("div");
    div.className = "empty-state";
    div.textContent = message || "No records found.";
    td.appendChild(div);
    tr.appendChild(td);
    tbody.replaceChildren(tr);
  }

  function statusBadgeClass(status) {
    const s = String(status || "").toLowerCase();
    if (s === "paid" || s === "complete" || s === "active") return "paid";
    if (s === "pending" || s === "refunded" || s === "refund_requested") return "pending";
    return "failed";
  }

  function normalizeGrowthStatus(status) {
    const normalized = String(status || "").trim().toUpperCase();
    if (!normalized) return "";
    if (normalized === "TRIALING") return "TRIAL";
    if (normalized === "PENDING") return "TRIAL";
    if (normalized === "CANCELED") return "CANCELLED";
    return normalized;
  }

  function resolveDisplayedGrowthStatus(subscription, fallbackStatus = "") {
    const normalized = normalizeGrowthStatus(subscription?.status || fallbackStatus);
    const graceEndsAt = String(subscription?.graceEndsAt || "").trim();
    if (normalized && normalized !== "INACTIVE") return normalized;
    if (graceEndsAt) {
      const parsed = new Date(graceEndsAt);
      if (Number.isFinite(parsed.getTime()) && parsed.getTime() >= Date.now()) {
        return "GRACE";
      }
    }
    return normalized;
  }

  function pickLatestTimestamp(values) {
    const rows = Array.isArray(values) ? values : [];
    let latestValue = "";
    let latestTime = 0;
    rows.forEach((value) => {
      const text = String(value || "").trim();
      if (!text) return;
      const parsed = new Date(text);
      const time = parsed.getTime();
      if (!Number.isFinite(time)) return;
      if (!latestValue || time > latestTime) {
        latestValue = text;
        latestTime = time;
      }
    });
    return latestValue || "";
  }

  function setPageMeta(tab) {
    if (el.pageTitle) el.pageTitle.textContent = TAB_TITLES[tab] || "Home";
    if (el.pageKicker) el.pageKicker.textContent = isSuperOwner() ? TAB_KICKERS[tab] || "Super Admin Portal" : "Support Console";
  }

  function currentSuperRole() {
    return String(state.profile?.superRole || "OWNER").trim().toUpperCase() === "SUPPORT" ? "SUPPORT" : "OWNER";
  }

  function isSuperOwner() {
    return currentSuperRole() === "OWNER";
  }

  function canOpenTab(tab) {
    return isSuperOwner() || SUPPORT_TABS.has(String(tab || ""));
  }

  function applySuperRoleUi() {
    const owner = isSuperOwner();
    document.body.dataset.superRole = currentSuperRole().toLowerCase();
    const betaHref = owner ? "/super/beta.html?v=super-beta" : "/super/support-beta.html?v=support-beta";
    const betaLabel = owner ? "Open super beta portal" : "Open support beta portal";
    [el.superBetaSwitch, el.superSidebarBetaSwitch].forEach((node) => {
      if (!node) return;
      node.href = betaHref;
      node.setAttribute("aria-label", betaLabel);
      node.title = betaLabel;
    });
    if (el.superSidebarBetaTitle) el.superSidebarBetaTitle.textContent = owner ? "Beta portal" : "Support beta";
    if (el.superSidebarBetaSubtitle) el.superSidebarBetaSubtitle.textContent = owner ? "New super experience" : "New support experience";
    $$(".nav-link[data-tab]").forEach((btn) => {
      const tab = btn.getAttribute("data-tab") || "";
      const allowed = canOpenTab(tab);
      if (!owner && !allowed) {
        btn.remove();
        return;
      }
      btn.classList.toggle("hidden", !allowed);
      btn.disabled = !allowed;
    });
    if (el.superPortalVersion) el.superPortalVersion.textContent = owner ? "v2.0 · Super Admin" : "v2.0 · Support";
    [
      el.openCreateChurchBtn,
      el.inviteChurchAdminBtn,
      el.startChurchGrowthTrialBtn,
      el.grantChurchAnchorTrialBtn,
      el.grantChurchPlusDiscountBtn,
      el.markChurchGrowthPastDueBtn,
      el.cancelChurchGrowthBtn,
      el.editChurchDetailsBtn,
      el.editChurchBankAccountsBtn,
      el.saveChurchAccountantAccessBtn,
      el.onboardingEditBtn,
      el.onboardingReplaceCipcBtn,
      el.onboardingReplaceRepresentativeIdBtn,
      el.onboardingReplaceProofOfAddressBtn,
      el.onboardingReplaceRepresentativeAuthorizationBtn,
      el.onboardingReplaceBankBtn,
      el.onboardingConfirmBankProofBtn,
      el.onboardingPauseChurchBtn,
      el.onboardingDeleteBtn,
      el.openCreateJobBtn,
      el.saveFormOrganizerReviewBtn,
      el.approveFormOrganizerBtn,
      el.pauseFormOrganizerBtn,
      el.rejectFormOrganizerBtn,
    ].forEach((node) => {
      if (!node) return;
      node.classList.toggle("hidden", !owner);
      node.disabled = !owner;
    });
  }

  function activateTab(tab, pushHistory = true) {
    if (!canOpenTab(tab)) tab = "churches";
    state.currentTab = tab;
    $$(".nav-link[data-tab]").forEach((btn) => {
      btn.classList.toggle("active", btn.getAttribute("data-tab") === tab);
    });
    $$(".panel[id^='panel-']").forEach((panel) => {
      panel.classList.toggle("hidden", panel.id !== `panel-${tab}`);
    });

    setPageMeta(tab);
    setSidebarOpen(false);

    if (pushHistory) {
      const nextPath = tabToPath(tab, state.selectedChurchId);
      if (window.location.pathname !== nextPath) {
        window.history.pushState({ tab, churchId: state.selectedChurchId }, "", nextPath);
      }
    }

    void ensureTabLoaded(tab);
  }

  async function openDashboardTarget(targetName, options = {}) {
    const target = String(targetName || "").trim().toLowerCase();
    if (!target) return;

    if (target === "transactions") {
      if (el.txStatusSelect) {
        const nextStatus = String(options.status || "PAID").trim().toUpperCase();
        el.txStatusSelect.value = nextStatus || "PAID";
      }
      if (el.txChurchSelect) {
        el.txChurchSelect.value = el.dashChurchSelect?.value || "";
      }
      if (el.txFromInput) {
        el.txFromInput.value = el.dashFromInput?.value || "";
      }
      if (el.txToInput) {
        el.txToInput.value = el.dashToInput?.value || "";
      }
      activateTab("transactions", true);
      await loadTransactions();
      return;
    }

    if (target === "funds") {
      if (el.fundChurchSelect) {
        el.fundChurchSelect.value = el.dashChurchSelect?.value || "";
      }
      activateTab("funds", true);
      await loadFunds();
      return;
    }

    if (target === "churches") {
      state.selectedChurchId = "";
      activateTab("churches", true);
      await loadChurches();
      return;
    }

    activateTab(target, true);
  }

  async function ensureAuth() {
    state.token = window.localStorage.getItem(TOKEN_KEY) || "";
    if (!state.token) {
      window.location.assign("/super/login/");
      return false;
    }

    try {
      const me = await apiRequest("/api/super/me");
      state.profile = me.profile || null;
      if (el.superName) el.superName.textContent = state.profile?.fullName || "Super Admin";
      if (el.superMeta) {
        const role = currentSuperRole() === "SUPPORT" ? "Support access" : "Platform-wide control";
        el.superMeta.textContent = `${state.profile?.email || "super@churpay.com"} · ${role}`;
      }
      applySuperRoleUi();
      startInactivityWatch();
      return true;
    } catch (err) {
      if (err.status === 403) {
        performLogout("", "/admin/");
      } else {
        performLogout();
      }
      return false;
    }
  }

  async function loadChurchOptions() {
    const data = await apiRequest("/api/super/churches" + buildQuery({ limit: 200, offset: 0 }));
    state.churches = Array.isArray(data.churches) ? data.churches : [];
    await populateChurchSelectsFromState();
  }

  async function loadFundsOptions() {
    const data = await apiRequest("/api/super/funds" + buildQuery({ limit: 300, offset: 0 }));
    state.funds = Array.isArray(data.funds) ? data.funds : [];

    const targets = [el.txFundSelect];
    targets.forEach((select) => {
      if (!select) return;
      const current = select.value;
      const firstOption = document.createElement("option");
      firstOption.value = "";
      firstOption.textContent = "All funds";
      select.replaceChildren(firstOption);
      state.funds.forEach((fund) => {
        const option = document.createElement("option");
        option.value = fund.id;
        option.textContent = `${fund.name} (${fund.churchName || "-"})`;
        select.appendChild(option);
      });
      if (current) select.value = current;
    });
  }

  async function loadDashboard() {
    const query = {
      churchId: el.dashChurchSelect?.value || "",
      from: el.dashFromInput?.value || "",
      to: el.dashToInput?.value || "",
    };
    renderSkeletonRows(el.dashboardRecentBody, 6, 6);
    renderSkeletonRows(el.providerPayoutsBody, 7, 4);
    const data = await apiRequest("/api/super/dashboard/summary" + buildQuery(query));

    const summary = data.summary || {};
    el.statTodayTotal.textContent = formatMoney(summary.todayTotal);
    el.statWeekTotal.textContent = formatMoney(summary.weekTotal);
    el.statMonthTotal.textContent = formatMoney(summary.monthTotal);
    if (el.statTotalProcessed) el.statTotalProcessed.textContent = formatMoney(summary.totalProcessed);
    if (el.statTotalPayfastFees) {
      el.statTotalPayfastFees.textContent = formatMoney(summary.totalProviderFees ?? summary.totalPayfastFees);
    }
    if (el.statTotalFeesCollected) el.statTotalFeesCollected.textContent = formatMoney(summary.totalFeesCollected);
    if (el.statFeeBreakdownFeesCollected) {
      el.statFeeBreakdownFeesCollected.textContent = formatMoney(summary.totalFeesCollected);
    }
    if (el.statTotalSuperadminCut) el.statTotalSuperadminCut.textContent = formatMoney(summary.totalSuperadminCut);
    if (el.statNetPlatformRevenue) el.statNetPlatformRevenue.textContent = formatMoney(summary.netPlatformRevenue);
    if (el.statCompanyNetPlatformRevenue) {
      el.statCompanyNetPlatformRevenue.textContent = formatMoney(summary.netPlatformRevenue);
    }
    if (el.statSubscriptionMonthTotal) {
      el.statSubscriptionMonthTotal.textContent = formatMoney(summary.subscriptionMonthTotal);
    }
    if (el.statSubscriptionTotal) {
      el.statSubscriptionTotal.textContent = formatMoney(summary.subscriptionTotal);
    }
    if (el.statSubscriptionTransactions) {
      el.statSubscriptionTransactions.textContent = String(summary.subscriptionTransactions || 0);
    }
    if (el.statMonthFeeTotal) {
      el.statMonthFeeTotal.textContent = formatMoney(summary.monthFeeTotal);
    }
    if (el.statProviderPayoutGross) {
      el.statProviderPayoutGross.textContent = formatMoney(summary.providerPayoutGross);
    }
    if (el.statProviderPayoutFees) {
      el.statProviderPayoutFees.textContent = formatMoney(summary.providerPayoutFees);
    }
    if (el.statProviderPayoutChurpayFees) {
      el.statProviderPayoutChurpayFees.textContent = formatMoney(summary.providerPayoutChurpayFees);
    }
    if (el.statProviderPayoutNetPayable) {
      el.statProviderPayoutNetPayable.textContent = formatMoney(summary.providerPayoutNetPayable);
    }
    renderFinancialBarChart(summary);
    el.statChurches.textContent = String(summary.activeChurches ?? summary.totalChurches ?? 0);
    if (el.statTotalChurches) el.statTotalChurches.textContent = String(summary.totalChurches || 0);
    if (el.statPendingOnboarding) el.statPendingOnboarding.textContent = String(summary.onboardingPending || 0);
    el.statFunds.textContent = String(summary.activeFunds || 0);
    el.statFailed.textContent = String(summary.failedPayments || 0);
    if (el.statActiveSubscriptions) el.statActiveSubscriptions.textContent = String(summary.activeSubscriptions || 0);
    if (el.statTrialingSubscriptions) el.statTrialingSubscriptions.textContent = String(summary.trialingSubscriptions || 0);
    if (el.statPastDueSubscriptions) el.statPastDueSubscriptions.textContent = String(summary.pastDueSubscriptions || 0);
    if (el.statProjectedMrr) el.statProjectedMrr.textContent = formatMoney(summary.projectedMrr);
    if (el.statProjectedArr) el.statProjectedArr.textContent = formatMoney(summary.projectedArr);
    if (el.statRenewalsNext30Days) el.statRenewalsNext30Days.textContent = String(summary.renewalsNext30Days || 0);

    if (Array.isArray(data.churches) && data.churches.length) {
      state.churches = data.churches;
      await populateChurchSelectsFromState();
    }

    const payoutRows = Array.isArray(data.providerPayouts) ? data.providerPayouts : [];
    if (!payoutRows.length) {
      renderEmpty(el.providerPayoutsBody, 7, "No provider payout rows yet.");
    } else {
      renderRowsWithFragment(
        el.providerPayoutsBody,
        payoutRows.map((row) => {
          const tr = document.createElement("tr");
          const provider = String(row.provider || "manual").toUpperCase();
          tr.appendChild(createTableCell(row.churchName || "-"));
          tr.appendChild(createTableCell(provider));
          tr.appendChild(createTableCell(`${formatMoney(row.grossAmount)} · ${row.transactionCount || 0}`));
          tr.appendChild(createTableCell(formatMoney(row.providerFeeAmount)));
          tr.appendChild(createTableCell(formatMoney(row.churpayFeeAmount)));
          tr.appendChild(createTableCell(formatMoney(row.churchPayableAmount)));
          tr.appendChild(createTableCell(formatDate(row.lastTransactionAt)));
          return tr;
        })
      );
    }

    const rows = Array.isArray(data.recentTransactions) ? data.recentTransactions : [];
    if (!rows.length) {
      renderEmpty(el.dashboardRecentBody, 6, "No recent platform transactions yet.");
      return;
    }

    renderRowsWithFragment(
      el.dashboardRecentBody,
      rows.map((row) => {
        const tr = document.createElement("tr");
        const status = String(row.status || "PAID").toUpperCase();
        tr.appendChild(createTableCell(row.reference || "-"));
        tr.appendChild(createTableCell(formatMoney(row.amount)));
        tr.appendChild(createTableCell(formatMoney(row.platformFeeAmount)));
        tr.appendChild(createTableCell(row.churchName || "-"));
        tr.appendChild(createTableCellWithBadge(statusBadgeClass(status), status));
        tr.appendChild(createTableCell(formatDate(row.createdAt)));
        return tr;
      })
    );
  }

  function payoutStatusMeta(status) {
    const normalized = String(status || "UNKNOWN").toUpperCase();
    if (normalized === "SUCCESS") return { className: "paid", label: "✓ SUCCESS", title: "" };
    if (normalized === "PENDING" || normalized === "UNKNOWN") {
      return {
        className: "pending",
        label: `◷ ${normalized}`,
        title: "Awaiting Paystack settlement. Local payouts usually settle in 1-3 working days.",
      };
    }
    if (normalized === "REVERSED") return { className: "inactive", label: "↺ REVERSED", title: "This payout was reversed by Paystack." };
    return { className: "failed", label: `! ${normalized}`, title: "This payout failed. Check Paystack or the church bank details." };
  }

  function payoutDisplayDate(row) {
    return row?.settlementDate || row?.settledAt || row?.initiatedAt || row?.createdAt || null;
  }

  function payoutReferenceCell(row) {
    const td = document.createElement("td");
    const code = String(row?.paystackTransferCode || "").trim();
    if (!code) {
      td.textContent = "-";
      return td;
    }
    const link = document.createElement("a");
    link.href = `https://dashboard.paystack.com/#/transfers/${encodeURIComponent(code)}`;
    link.target = "_blank";
    link.rel = "noopener";
    link.textContent = code;
    td.appendChild(link);
    return td;
  }

  function renderPayoutAnomalies(anomalies = {}) {
    if (!el.payoutAnomalyStrip) return new Set();
    const overdue = Array.isArray(anomalies.overdue) ? anomalies.overdue : [];
    const failed = Array.isArray(anomalies.failed) ? anomalies.failed : [];
    const drift = Array.isArray(anomalies.drift) ? anomalies.drift : [];
    const ids = new Set([...overdue, ...failed, ...drift].map((row) => row?.id).filter(Boolean));
    const total = overdue.length + failed.length + drift.length;
    if (!total) {
      el.payoutAnomalyStrip.classList.add("hidden");
      el.payoutAnomalyStrip.textContent = "";
      return ids;
    }
    el.payoutAnomalyStrip.classList.remove("hidden");
    el.payoutAnomalyStrip.textContent = `${overdue.length} overdue · ${failed.length} failed/reversed · ${drift.length} drift`;
    return ids;
  }

  function renderPayoutSummary(data = {}, rows = []) {
    const summary = data.summary || {};
    const settled = summary.settled || {};
    const pending = summary.pending || {};
    const failedCount = rows.filter((row) => ["FAILED", "REVERSED"].includes(String(row.status || "").toUpperCase())).length;
    if (el.payoutSettledTotal) el.payoutSettledTotal.textContent = formatMoney(settled.totalZar || 0);
    if (el.payoutPendingTotal) el.payoutPendingTotal.textContent = formatMoney(pending.totalZar || 0);
    if (el.payoutSuccessCount) el.payoutSuccessCount.textContent = formatCount(settled.count || 0);
    if (el.payoutFailedCount) el.payoutFailedCount.textContent = formatCount(failedCount);
  }

  async function loadPayouts() {
    renderSkeletonRows(el.payoutsBody, 6, 6);
    if (el.payoutsMeta) el.payoutsMeta.textContent = "Loading payouts...";
    const query = {
      status: el.payoutStatusSelect?.value || "ALL",
      churchSearch: el.payoutChurchSearchInput?.value || "",
      from: el.payoutFromInput?.value || "",
      to: el.payoutToInput?.value || "",
      limit: 100,
      offset: 0,
    };

    const [data, anomalies] = await Promise.all([
      apiRequest("/api/super/payouts" + buildQuery(query)),
      apiRequest("/api/super/payouts/anomalies"),
    ]);
    const anomalyIds = renderPayoutAnomalies(anomalies);
    let rows = Array.isArray(data.payouts) ? data.payouts : [];
    renderPayoutSummary(data, rows);
    if (el.payoutAnomaliesOnlyInput?.checked) {
      rows = rows.filter((row) => anomalyIds.has(row.id));
    }

    if (!rows.length) {
      renderEmpty(el.payoutsBody, 6, "No payouts match these filters.");
      if (el.payoutsMeta) el.payoutsMeta.textContent = "Showing 0 payouts";
      return;
    }

    renderRowsWithFragment(
      el.payoutsBody,
      rows.map((row) => {
        const tr = document.createElement("tr");
        const status = String(row.status || "UNKNOWN").toUpperCase();
        const bank = [row.bankName, row.bankAccountLast4 ? `•••• ${row.bankAccountLast4}` : ""].filter(Boolean).join(" ");
        tr.appendChild(createTableCell(row.churchName || "-"));
        tr.appendChild(createTableCell(formatDate(payoutDisplayDate(row))));
        const amountLines = [
          `Gross ${formatMoney(row.grossProcessedAmount || row.amountZar)}`,
          `Net ${formatMoney(row.netToChurchAmount || row.amountZar)}`,
          `Paystack ${formatMoney(row.providerFeeAmount || 0)}`,
          `ChurPay ${formatMoney(row.platformFeeAmount || 0)}`,
        ];
        tr.appendChild(createTableCell(amountLines.join(" · ")));
        const statusMeta = payoutStatusMeta(status);
        tr.appendChild(createTableCellWithBadge(statusMeta.className, statusMeta.label, statusMeta.title));
        tr.appendChild(createTableCell(bank || "-"));
        tr.appendChild(payoutReferenceCell(row));
        return tr;
      })
    );
    const total = Number(data.meta?.count || rows.length);
    if (el.payoutsMeta) el.payoutsMeta.textContent = `Showing ${formatCount(rows.length)} of ${formatCount(total)} payouts`;
  }

  async function loadAnalytics() {
    const days = Math.min(Math.max(Number(el.analyticsDaysSelect?.value || 30), 7), 90);
    if (el.analyticsMeta) el.analyticsMeta.textContent = "Loading website analytics...";
    renderSkeletonRows(el.analyticsTopPagesBody, 4, 5);
    renderSkeletonRows(el.analyticsGrowthBody, 5, 5);
    renderInlineChart(el.analyticsTrafficChart, [], [], "Loading traffic trend...");
    renderInlineChart(el.analyticsPipelineChart, [], [], "Loading growth trend...");

    const data = await apiRequest("/api/super/analytics/overview" + buildQuery({ days }));
    const analytics = data.analytics || {};
    const internal = analytics.internal || {};
    const ga4 = analytics.ga4 || {};
    const summary = ga4.summary || {};
    const totals = internal.totals || {};

    if (el.analyticsSessionsTotal) el.analyticsSessionsTotal.textContent = String(summary.sessions || 0);
    if (el.analyticsPageViewsTotal) el.analyticsPageViewsTotal.textContent = String(summary.pageViews || 0);
    if (el.analyticsBookingsTotal) el.analyticsBookingsTotal.textContent = String(totals.demoBookings || 0);
    if (el.analyticsContactMessagesTotal) el.analyticsContactMessagesTotal.textContent = String(totals.contactMessages || 0);
    if (el.analyticsTrialsTotal) el.analyticsTrialsTotal.textContent = String(totals.trialStarts || 0);
    if (el.analyticsNewMembersTotal) el.analyticsNewMembersTotal.textContent = String(totals.newMembers || 0);

    if (el.analyticsMeta) {
      const parts = [`Last ${days} days`];
      if (ga4.lastRefreshedAt) parts.push(`GA4 refreshed ${formatDate(ga4.lastRefreshedAt)}`);
      if (ga4.error) parts.push(`GA4 issue: ${ga4.error}`);
      el.analyticsMeta.textContent = parts.join(" | ");
    }

    const topPages = Array.isArray(ga4.topPages) ? ga4.topPages : [];
    if (!topPages.length) {
      renderEmpty(el.analyticsTopPagesBody, 4, "No top page data available.");
    } else {
      renderRowsWithFragment(
        el.analyticsTopPagesBody,
        topPages.slice(0, 8).map((row) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(row.pagePath || "/"));
          tr.appendChild(createTableCell(row.pageViews || 0));
          tr.appendChild(createTableCell(row.sessions || 0));
          tr.appendChild(createTableCell(row.activeUsers || 0));
          return tr;
        })
      );
    }

    const growthRows = Array.isArray(internal.daily) ? internal.daily : [];
    if (!growthRows.length) {
      renderEmpty(el.analyticsGrowthBody, 5, "No growth trend data available.");
    } else {
      renderRowsWithFragment(
        el.analyticsGrowthBody,
        growthRows.slice(-10).map((row) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(row.date || "-"));
          tr.appendChild(createTableCell(row.demoBookings || 0));
          tr.appendChild(createTableCell(row.contactMessages || 0));
          tr.appendChild(createTableCell(row.trialStarts || 0));
          tr.appendChild(createTableCell(row.newMembers || 0));
          return tr;
        })
      );
    }

    renderInlineChart(
      el.analyticsTrafficChart,
      Array.isArray(ga4.trend) ? ga4.trend : [],
      [
        { key: "sessions", label: "Sessions", color: "var(--primary)" },
        { key: "pageViews", label: "Page views", color: "var(--cp-teal, #09A895)" },
      ],
      "No traffic trend available."
    );

    renderInlineChart(
      el.analyticsPipelineChart,
      growthRows,
      [
        { key: "demoBookings", label: "Bookings", color: "var(--primary)" },
        { key: "contactMessages", label: "Messages", color: "var(--cp-teal, #09A895)" },
        { key: "trialStarts", label: "Trials", color: "var(--cp-ink, #000000)" },
        { key: "newMembers", label: "New members", color: "var(--admin-color-text-muted)" },
      ],
      "No growth trend available."
    );
  }

  function bookingStatusBadgeClass(status) {
    const value = String(status || "").toUpperCase();
    if (value === "CONFIRMED") return "active";
    if (value === "BOOKED") return "pending";
    return "inactive";
  }

  function bookingNextStepLabel(status) {
    const value = String(status || "").toUpperCase();
    if (value === "CONFIRMED") return "Start onboarding";
    if (value === "BOOKED") return "Confirm slot";
    return "Re-engage lead";
  }

  async function updateBookingStatus(bookingId, status) {
    await apiRequest(`/api/super/bookings/demo/${encodeURIComponent(String(bookingId || ""))}`, {
      method: "PATCH",
      body: { status },
    });
    toast(`Booking marked ${String(status || "").toLowerCase()}`, "success");
    await loadBookings();
  }

  async function loadBookings() {
    const query = {
      status: el.bookingsStatusSelect?.value || "",
      search: el.bookingsSearchInput?.value || "",
      limit: el.bookingsLimitInput?.value || 50,
      offset: 0,
    };
    state.bookingsFilters = {
      ...state.bookingsFilters,
      status: query.status,
      search: query.search,
      limit: Number(query.limit || 50),
      offset: 0,
    };

    renderSkeletonRows(el.bookingsBody, 7, 5);
    renderSkeletonRows(el.crmPipelineBody, 7, 5);
    renderInlineChart(el.crmTrendChart, [], [], "Loading growth demand graph...");
    if (el.bookingsMeta) el.bookingsMeta.textContent = "Loading growth ops...";
    if (el.crmPipelineMeta) el.crmPipelineMeta.textContent = "Loading growth pipeline...";

    const [bookingsData, churchesData, onboardingData, analyticsData] = await Promise.all([
      apiRequest("/api/super/bookings/demo" + buildQuery(query)),
      apiRequest("/api/super/churches" + buildQuery({ limit: 200, offset: 0 })),
      apiRequest("/api/super/church-onboarding" + buildQuery({ status: "pending", limit: 1, offset: 0 })),
      apiRequest("/api/super/analytics/overview" + buildQuery({ days: 30 })),
    ]);

    const bookings = Array.isArray(bookingsData.bookings) ? bookingsData.bookings : [];
    const churches = Array.isArray(churchesData.churches) ? churchesData.churches : [];
    const pendingOnboarding = Number(onboardingData?.meta?.count || 0);
    const activeGrowth = churches.filter((church) => resolveDisplayedGrowthStatus(church.operationsSubscription, church.growthStatus) === "ACTIVE").length;
    const atRisk = churches.filter((church) => {
      const status = resolveDisplayedGrowthStatus(church.operationsSubscription, church.growthStatus);
      return status === "PAST_DUE" || status === "GRACE";
    }).length;
    const bookedTotal = bookings.filter((row) => ["BOOKED", "CONFIRMED"].includes(String(row.bookingStatus || "").toUpperCase())).length;

    if (el.crmLeadsTotal) el.crmLeadsTotal.textContent = String(bookingsData?.meta?.count || bookings.length || 0);
    if (el.crmBookedTotal) el.crmBookedTotal.textContent = String(bookedTotal);
    if (el.crmPendingOnboardingTotal) el.crmPendingOnboardingTotal.textContent = String(pendingOnboarding);
    if (el.crmGrowthActiveTotal) el.crmGrowthActiveTotal.textContent = String(activeGrowth);
    if (el.crmAtRiskTotal) el.crmAtRiskTotal.textContent = String(atRisk);
    if (el.crmPipelineRowsTotal) el.crmPipelineRowsTotal.textContent = String(bookings.length);

    if (el.bookingsMeta) {
      const returned = Number(bookingsData?.meta?.returned || bookings.length || 0);
      const total = Number(bookingsData?.meta?.count || bookings.length || 0);
      el.bookingsMeta.textContent = `Showing ${returned} of ${total} demo bookings.`;
    }
    if (el.crmPipelineMeta) {
      el.crmPipelineMeta.textContent = `Live queue: ${bookings.length} rows | Pending onboarding: ${pendingOnboarding} | At risk: ${atRisk}`;
    }

    if (!bookings.length) {
      renderEmpty(el.bookingsBody, 7, "No demo bookings found.");
      renderEmpty(el.crmPipelineBody, 7, "No growth pipeline rows found.");
    } else {
      renderRowsWithFragment(
        el.crmPipelineBody,
        bookings.map((row) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(row.churchName || "-"));
          tr.appendChild(createTableCell(String(row.bookingStatus || "BOOKED").toUpperCase()));
          tr.appendChild(createTableCell(row.meetingType || "Demo"));
          tr.appendChild(createTableCell(row.fullName || row.email || row.phone || "-"));
          tr.appendChild(createTableCell("Demo request"));
          tr.appendChild(createTableCell(bookingNextStepLabel(row.bookingStatus)));
          tr.appendChild(createTableCell(formatDate(row.createdAt)));
          return tr;
        })
      );

      renderRowsWithFragment(
        el.bookingsBody,
        bookings.map((row) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(row.churchName || "-"));
          tr.appendChild(createTableCell(row.fullName || row.email || row.phone || "-"));
          tr.appendChild(createTableCell([row.preferredDate || "-", row.preferredTime || ""].filter(Boolean).join(" ")));
          tr.appendChild(createTableCell(row.meetingType || "-"));
          tr.appendChild(createTableCellWithBadge(bookingStatusBadgeClass(row.bookingStatus), String(row.bookingStatus || "BOOKED").toUpperCase()));
          tr.appendChild(createTableCell(formatDate(row.createdAt)));
          const actionsTd = document.createElement("td");
          actionsTd.style.whiteSpace = "nowrap";
          if (String(row.bookingStatus || "").toUpperCase() !== "CONFIRMED") {
            const confirmBtn = createSuperRowActionButton("Confirm", "booking-confirm", row.id, "btn ghost");
            actionsTd.appendChild(confirmBtn);
          }
          if (String(row.bookingStatus || "").toUpperCase() !== "CANCELED") {
            const cancelBtn = createSuperRowActionButton("Cancel", "booking-cancel", row.id, "btn ghost");
            actionsTd.appendChild(cancelBtn);
          }
          tr.appendChild(actionsTd);
          return tr;
        })
      );
    }

    const internal = analyticsData?.analytics?.internal || {};
    const daily = Array.isArray(internal.daily) ? internal.daily : [];
    if (el.crmTrendMeta) {
      el.crmTrendMeta.textContent = `Bookings and trials trend over the last ${Number(internal.days || 30)} days.`;
    }
    renderInlineChart(
      el.crmTrendChart,
      daily,
      [
        { key: "demoBookings", label: "Bookings", color: "var(--primary)" },
        { key: "trialStarts", label: "Trials", color: "var(--cp-teal, #09A895)" },
      ],
      "No growth demand data available."
    );
  }

  async function populateChurchSelectsFromState() {
    function fillChurchSelect(select, firstOptionLabel) {
      if (!select) return;
      const current = select.value;
      const firstOption = document.createElement("option");
      firstOption.value = "";
      firstOption.textContent = firstOptionLabel;
      select.replaceChildren(firstOption);
      state.churches.forEach((church) => {
        const option = document.createElement("option");
        option.value = church.id;
        option.textContent = church.name;
        select.appendChild(option);
      });
      if (current) select.value = current;
    }

    const churchSelectTargets = [
      el.dashChurchSelect,
      el.txChurchSelect,
      el.fundChurchSelect,
      el.projectChurchSelect,
      el.memberChurchSelect,
      el.jobsChurchSelect,
    ];
    churchSelectTargets.forEach((select) => fillChurchSelect(select, "All churches"));
    fillChurchSelect(el.jobChurchSelect, "All churches / platform-wide");
  }

  function selectedChurchById(id) {
    return state.churchRows.find((church) => church.id === id) || state.churches.find((church) => church.id === id) || null;
  }

  function createChurchDetailFallback(church) {
    return {
      church: church || null,
      churchOperationsSubscription: null,
      funds: [],
      transactions: [],
      admins: [],
      bankAccounts: [],
    };
  }

  async function loadChurches() {
    renderSkeletonRows(el.churchesBody, 5, 6);
    const data = await apiRequest(
      "/api/super/churches" +
        buildQuery({
          search: el.churchSearchInput?.value || "",
          limit: Number(el.churchLimitInput?.value || 50),
          offset: 0,
        })
    );

    const rows = Array.isArray(data.churches) ? data.churches : [];
    state.churchRows = rows;

    if (el.churchesMeta) {
      el.churchesMeta.textContent = `Showing ${rows.length} church${rows.length === 1 ? "" : "es"} in the workspace.`;
    }

    if (!rows.length) {
      renderEmpty(el.churchesBody, 6, "No churches found.");
      return;
    }

    renderRowsWithFragment(
      el.churchesBody,
      rows.map((church) => {
        const tr = document.createElement("tr");
        const active = !!church.active;
        const growthStatus = resolveDisplayedGrowthStatus(church.churchOperationsSubscription, church.operationsSubscriptionStatus || church.subscriptionStatus || church.growthStatus);
        const growthBadgeClass =
          growthStatus === "ACTIVE"
            ? "active"
            : growthStatus === "TRIAL" || growthStatus === "TRIALING"
              ? "pending"
              : growthStatus === "PAST_DUE" || growthStatus === "CANCELLED" || growthStatus === "INACTIVE"
                ? "inactive"
                : "pending";
        const canActivateGrowth = growthStatus !== "ACTIVE" && growthStatus !== "TRIAL" && growthStatus !== "TRIALING";
        const createdLabel = formatDate(church.createdAt);

        const nameTd = document.createElement("td");
        nameTd.className = "super-church-name-cell";
        const nameDiv = document.createElement("div");
        nameDiv.className = "super-church-name";
        nameDiv.textContent = church.name || "-";
        const sublineDiv = document.createElement("div");
        sublineDiv.className = "super-church-subline";
        const tierDisplay = church.platformFeeTierDisplay || church.platformFeeTierLabel || "Starter";
        sublineDiv.textContent = `${active ? "Live church workspace" : "Paused church workspace"} · ${tierDisplay}`;
        nameTd.append(nameDiv, sublineDiv);
        tr.appendChild(nameTd);

        const codeTd = document.createElement("td");
        const codePill = document.createElement("span");
        codePill.className = "super-church-code-pill";
        codePill.textContent = church.joinCode || "-";
        codeTd.appendChild(codePill);
        tr.appendChild(codeTd);

        tr.appendChild(createTableCellWithBadge(active ? "active" : "inactive", active ? "Active" : "Paused"));
        tr.appendChild(createTableCellWithBadge(["PAST_DUE", "GRACE"].includes(growthStatus) ? "inactive" : growthBadgeClass, ["PAST_DUE", "GRACE"].includes(growthStatus) ? "Payment failed" : growthStatus || "Setup"));

        const dateTd = createTableCell(createdLabel);
        dateTd.className = "super-church-date-cell";
        tr.appendChild(dateTd);

        const actionsTd = document.createElement("td");
        actionsTd.className = "actions-cell super-church-actions-cell";
        actionsTd.appendChild(createSuperRowActionButton("Open", "view", church.id));
        if (canActivateGrowth) {
          actionsTd.appendChild(createSuperRowActionButton("Activate Growth", "activate-growth", church.id));
        }
        actionsTd.appendChild(
          createSuperRowActionButton("Pause", "toggle", church.id, "btn ghost", { active: active ? "1" : "0" })
        );
        actionsTd.lastChild.textContent = active ? "Pause" : "Enable";
        actionsTd.appendChild(
          createSuperRowActionButton(
            "Delete",
            "delete",
            church.id,
            "btn danger",
            {},
            active,
            active ? "Pause this church before deleting" : ""
          )
        );
        tr.appendChild(actionsTd);
        return tr;
      })
    );
  }

  function openChurchDialog(church) {
    state.churchDialogMode = church ? "edit" : "create";
    state.churchDialogId = church ? church.id : "";

    el.churchDialogTitle.textContent = church ? "Edit church" : "Create church";
    if (el.churchDialogMeta) {
      el.churchDialogMeta.textContent = church
        ? "Review the church identity and activation state here, then continue into bank accounts and access from the detail workspace."
        : "Create the church record first, then continue into bank accounts and accountant access from the detail workspace.";
    }
    el.churchDialogSaveBtn.textContent = church ? "Update church" : "Create church";
    el.churchDialogName.value = church?.name || "";
    el.churchDialogJoinCode.value = church?.joinCode || "";
    if (el.churchDialogLogoUrl) el.churchDialogLogoUrl.value = church?.logoUrl || "";
    if (el.churchDialogLogoFile) el.churchDialogLogoFile.value = "";
    renderChurchDialogLogoPreview(church?.logoUrl || "");
    if (el.churchDialogPlatformFeeTier) {
      el.churchDialogPlatformFeeTier.value = church?.platformFeeTier || "STARTER";
    }
    if (el.churchDialogMessagingTier) {
      el.churchDialogMessagingTier.value = church?.messagingTier || "STARTER";
    }
    if (el.churchDialogMessagingAllowanceOverride) {
      el.churchDialogMessagingAllowanceOverride.value = church?.messagingAllowanceOverride == null ? "" : String(church.messagingAllowanceOverride);
    }
    if (el.churchDialogAddressLine1) el.churchDialogAddressLine1.value = church?.addressLine1 || "";
    if (el.churchDialogAddressLine2) el.churchDialogAddressLine2.value = church?.addressLine2 || "";
    if (el.churchDialogCity) el.churchDialogCity.value = church?.city || "";
    if (el.churchDialogProvince) el.churchDialogProvince.value = church?.province || "";
    if (el.churchDialogPostalCode) el.churchDialogPostalCode.value = church?.postalCode || "";
    if (el.churchDialogCountry) el.churchDialogCountry.value = church?.country || "";
    if (el.churchDialogContactName) el.churchDialogContactName.value = church?.contactName || "";
    if (el.churchDialogContactPhone) el.churchDialogContactPhone.value = church?.contactPhone || "";
    if (el.churchDialogContactEmail) el.churchDialogContactEmail.value = church?.contactEmail || "";
    if (el.churchDialogPastorFullName) el.churchDialogPastorFullName.value = church?.pastorFullName || "";
    if (el.churchDialogPastorPhone) el.churchDialogPastorPhone.value = church?.pastorPhone || "";
    if (el.churchDialogPastorEmail) el.churchDialogPastorEmail.value = church?.pastorEmail || "";
    el.churchDialogActive.checked = church ? !!church.active : true;
    const settings = church?.adminPortalSettings && typeof church.adminPortalSettings === "object" ? church.adminPortalSettings : {};
    if (el.churchDialogModuleChurchLife) el.churchDialogModuleChurchLife.checked = settings.churchLifeEnabled !== false;
    if (el.churchDialogModuleComms) el.churchDialogModuleComms.checked = settings.communicationsEnabled !== false;
    if (el.churchDialogModuleVolunteers) el.churchDialogModuleVolunteers.checked = settings.volunteersEnabled === true;
    if (el.churchDialogModuleProjects) el.churchDialogModuleProjects.checked = settings.projectsEnabled !== false;
    if (el.churchDialogModulePayroll) el.churchDialogModulePayroll.checked = settings.payrollEnabled === true;
    if (el.churchDialogClassicCutoverNudge) el.churchDialogClassicCutoverNudge.checked = settings.classicCutoverNudgeEnabled !== false;
    syncChurchDialogTierFeatureLocks();

    if (el.churchDialog && typeof el.churchDialog.showModal === "function") {
      el.churchDialog.showModal();
      window.setTimeout(() => el.churchDialogName?.focus(), 20);
    }
  }

  async function saveChurchFromDialog() {
    const name = String(el.churchDialogName.value || "").trim();
    const joinCode = String(el.churchDialogJoinCode.value || "").trim();
    const platformFeeTier = String(el.churchDialogPlatformFeeTier?.value || "STARTER").trim();
    const messagingTier = String(el.churchDialogMessagingTier?.value || "STARTER").trim();
    const messagingAllowanceOverrideRaw = String(el.churchDialogMessagingAllowanceOverride?.value || "").trim();
    const active = !!el.churchDialogActive.checked;

    if (!name) {
      toast("Church name is required", "error");
      return;
    }

    const body = { name };
    if (joinCode) body.joinCode = joinCode;
    if (platformFeeTier) body.platformFeeTier = platformFeeTier;
    body.logoUrl = String(el.churchDialogLogoUrl?.value || "").trim();
    body.messagingTier = messagingTier || "STARTER";
    body.messagingAllowanceOverride = messagingAllowanceOverrideRaw ? Number(messagingAllowanceOverrideRaw) : null;
    body.addressLine1 = String(el.churchDialogAddressLine1?.value || "").trim();
    body.addressLine2 = String(el.churchDialogAddressLine2?.value || "").trim();
    body.city = String(el.churchDialogCity?.value || "").trim();
    body.province = String(el.churchDialogProvince?.value || "").trim();
    body.postalCode = String(el.churchDialogPostalCode?.value || "").trim();
    body.country = String(el.churchDialogCountry?.value || "").trim();
    body.contactName = String(el.churchDialogContactName?.value || "").trim();
    body.contactPhone = String(el.churchDialogContactPhone?.value || "").trim();
    body.contactEmail = String(el.churchDialogContactEmail?.value || "").trim();
    body.pastorFullName = String(el.churchDialogPastorFullName?.value || "").trim();
    body.pastorPhone = String(el.churchDialogPastorPhone?.value || "").trim();
    body.pastorEmail = String(el.churchDialogPastorEmail?.value || "").trim();
    if (state.churchDialogMode === "edit") body.active = active;
    const churchLifeAllowed = platformTierAllowsChurchLife(platformFeeTier);
    const payrollAllowed = platformTierAllowsPayroll(platformFeeTier);
    const portalSettings = {
      churchLifeEnabled: churchLifeAllowed && !!el.churchDialogModuleChurchLife?.checked,
      communicationsEnabled: !!el.churchDialogModuleComms?.checked,
      volunteersEnabled: !!el.churchDialogModuleVolunteers?.checked,
      projectsEnabled: !!el.churchDialogModuleProjects?.checked,
      payrollEnabled: payrollAllowed && !!el.churchDialogModulePayroll?.checked,
      classicCutoverNudgeEnabled: !!el.churchDialogClassicCutoverNudge?.checked,
    };

    let changedChurchId = "";
    if (state.churchDialogMode === "create") {
      const created = await apiRequest("/api/super/churches", { method: "POST", body });
      const createdChurch = created?.church;
      if (createdChurch?.id) state.selectedChurchId = createdChurch.id;
      changedChurchId = createdChurch?.id || "";
      toast("Church created", "success");
    } else {
      await apiRequest(`/api/super/churches/${encodeURIComponent(state.churchDialogId)}`, {
        method: "PATCH",
        body,
      });
      state.selectedChurchId = state.churchDialogId;
      changedChurchId = state.churchDialogId;
      toast("Church updated", "success");
    }

    if (changedChurchId) {
      await apiRequest(`/api/super/churches/${encodeURIComponent(changedChurchId)}/admin-portal-settings`, {
        method: "PATCH",
        body: { portalSettings },
      });
    }

    el.churchDialog.close("ok");
    await loadChurches();
    await loadChurchDetail(state.selectedChurchId);
    openChurchDetailDialog();
  }

  function createTableCell(value) {
    const td = document.createElement("td");
    td.textContent = value == null || value === "" ? "-" : String(value);
    return td;
  }

  function createBadge(className, label) {
    const badge = document.createElement("span");
    badge.className = `badge ${className}`;
    badge.textContent = label;
    return badge;
  }

  function createTableCellWithBadge(className, label, title = "") {
    const td = document.createElement("td");
    const badge = createBadge(className, label);
    if (title) badge.title = title;
    td.appendChild(badge);
    return td;
  }

  function renderRowsWithFragment(tbody, rows) {
    const fragment = document.createDocumentFragment();
    rows.forEach((row) => fragment.appendChild(row));
    tbody.replaceChildren(fragment);
  }

  function createActionButton(label, action, id, className = "btn ghost") {
    const button = document.createElement("button");
    button.className = className;
    button.type = "button";
    button.dataset.onboardingAction = action;
    button.dataset.id = id;
    button.textContent = label;
    return button;
  }

  function createSuperRowActionButton(label, action, id, className = "btn ghost", extraData = {}, disabled = false, title = "") {
    const button = document.createElement("button");
    button.className = className;
    button.type = "button";
    button.dataset.action = action;
    button.dataset.id = id;
    Object.entries(extraData || {}).forEach(([key, value]) => {
      button.dataset[key] = value;
    });
    button.disabled = !!disabled;
    if (title) button.title = title;
    button.textContent = label;
    return button;
  }

  function createDatasetButton(label, datasetEntries, className = "btn ghost", disabled = false, title = "") {
    const button = document.createElement("button");
    button.className = className;
    button.type = "button";
    Object.entries(datasetEntries || {}).forEach(([key, value]) => {
      button.dataset[key] = value;
    });
    button.disabled = !!disabled;
    if (title) button.title = title;
    button.textContent = label;
    return button;
  }

  function createChurchSummaryItem(label, value, options = {}) {
    const item = document.createElement("div");
    item.className = `church-paystack-summary-item${options.emphasis ? " is-emphasis" : ""}`;
    const labelEl = document.createElement("span");
    labelEl.textContent = label;
    const valueEl = document.createElement("strong");
    valueEl.textContent = value || "-";
    item.append(labelEl, valueEl);
    return item;
  }

  function renderChurchPaystackSummary(paystackStatus) {
    if (!el.churchPaystackSummary) return;
    el.churchPaystackSummary.replaceChildren();
    const hasPaystackDetail = !!(
      paystackStatus?.connected ||
      paystackStatus?.accountName ||
      paystackStatus?.accountLast4 ||
      paystackStatus?.settlementBank ||
      paystackStatus?.subaccountCode ||
      paystackStatus?.lastAttemptStatus ||
      paystackStatus?.lastAttemptError
    );
    if (!hasPaystackDetail) {
      el.churchPaystackSummary.classList.add("hidden");
      return;
    }

    const statusText = paystackStatus?.connected
      ? "Connected"
      : paystackStatus?.lastAttemptStatus || "Pending setup";
    const items = [
      createChurchSummaryItem("Paystack", statusText, { emphasis: paystackStatus?.connected }),
      createChurchSummaryItem("Account name", paystackStatus?.accountName || "Not provided"),
      createChurchSummaryItem("Settlement bank", paystackStatus?.settlementBank || "Not provided"),
      createChurchSummaryItem("Account", paystackStatus?.accountLast4 ? `Ending ${paystackStatus.accountLast4}` : "Not provided"),
    ];
    if (paystackStatus?.subaccountCode) {
      items.push(createChurchSummaryItem("Subaccount", paystackStatus.subaccountCode));
    }
    if (paystackStatus?.lastAttemptError && !paystackStatus?.connected) {
      items.push(createChurchSummaryItem("Last Paystack error", paystackStatus.lastAttemptError));
    }
    el.churchPaystackSummary.append(...items);
    el.churchPaystackSummary.classList.remove("hidden");
  }

  const GENERIC_SETTLEMENT_NAME_TOKENS = new Set([
    "the",
    "of",
    "and",
    "church",
    "ministry",
    "ministries",
    "assembly",
    "assemblies",
    "congregation",
    "community",
    "international",
    "sa",
    "south",
    "africa",
    "npo",
    "npc",
    "pty",
    "ltd",
    "limited",
    "trust",
    "account",
    "business",
    "enterprise",
    "enterprises",
    "entrepreneurship",
    "trading",
    "ta",
  ]);

  function normalizeSettlementName(value) {
    return String(value || "")
      .normalize("NFKD")
      .replace(/[\u0300-\u036f]/g, "")
      .toLowerCase()
      .replace(/&/g, " and ")
      .replace(/[^a-z0-9]+/g, " ")
      .trim();
  }

  function settlementNameMatchesChurch(churchName, accountName) {
    const church = normalizeSettlementName(churchName);
    const account = normalizeSettlementName(accountName);
    if (!church || !account) return false;
    const churchCompact = church.replace(/\s+/g, "");
    const accountCompact = account.replace(/\s+/g, "");
    if (accountCompact.includes(churchCompact) || churchCompact.includes(accountCompact)) return true;
    const churchTokens = new Set(church.split(/\s+/).filter((token) => token && !GENERIC_SETTLEMENT_NAME_TOKENS.has(token)));
    const accountTokens = new Set(account.split(/\s+/).filter((token) => token && !GENERIC_SETTLEMENT_NAME_TOKENS.has(token)));
    const requiredOverlap = Math.min(2, churchTokens.size, accountTokens.size);
    if (!requiredOverlap) return false;
    const overlap = [...churchTokens].filter((token) => accountTokens.has(token));
    return overlap.length >= requiredOverlap;
  }

  function createComplianceItem(label, ok, detail = "") {
    const item = document.createElement("div");
    item.className = `compliance-item ${ok ? "is-ok" : "is-attention"}`;
    const mark = document.createElement("span");
    mark.className = "compliance-item-mark";
    mark.textContent = ok ? "✓" : "!";
    const copy = document.createElement("div");
    const title = document.createElement("strong");
    title.textContent = label;
    copy.appendChild(title);
    if (detail) {
      const detailEl = document.createElement("span");
      detailEl.textContent = detail;
      copy.appendChild(detailEl);
    }
    item.append(mark, copy);
    return item;
  }

  function renderChurchComplianceReview({ church, bankAccounts, paystackStatus, admins, detailUnavailable, unavailableMessage }) {
    if (!el.churchComplianceStatus || !el.churchComplianceChecklist || !el.churchComplianceRiskList) return;

    el.churchComplianceChecklist.replaceChildren();
    el.churchComplianceRiskList.replaceChildren();

    if (!church || detailUnavailable) {
      el.churchComplianceStatus.textContent = detailUnavailable ? unavailableMessage : "Select a church to review compliance.";
      el.churchComplianceStatus.className = "compliance-status-strip is-attention";
      el.churchComplianceChecklist.appendChild(createComplianceItem("Church selected", false, "Open a church record first."));
      el.churchComplianceRiskList.appendChild(createComplianceItem("Review unavailable", false, "Compliance checks need the church detail payload."));
      if (el.pauseChurchSettlementBtn) el.pauseChurchSettlementBtn.disabled = true;
      if (el.reviewChurchBankAccountsBtn) el.reviewChurchBankAccountsBtn.disabled = true;
      if (el.churchComplianceMeta) el.churchComplianceMeta.textContent = "Direct settlement must remain paused until KYB and bank proof are clean.";
      return;
    }

    const savedAccounts = Array.isArray(bankAccounts) ? bankAccounts : [];
    const primaryAccount = savedAccounts.find((acct) => acct?.isPrimary) || savedAccounts[0] || null;
    const paystackConnected = !!paystackStatus?.connected;
    const hasSubaccount = !!String(paystackStatus?.subaccountCode || "").trim();
    const hasContact = !!(church.contactEmail || church.contactPhone || church.contactName || church.pastorEmail || church.pastorPhone);
    const hasAdmin = Array.isArray(admins) && admins.length > 0;
    const bankVerified = String(primaryAccount?.verificationStatus || "").toLowerCase() === "verified";
    const bankHolderMatches =
      !!primaryAccount && settlementNameMatchesChurch(church.name, primaryAccount.verifiedAccountName || primaryAccount.accountName);
    const providerAccountMatches = !paystackStatus?.accountName || settlementNameMatchesChurch(church.name, paystackStatus.accountName);
    const lastAttemptError = String(paystackStatus?.lastAttemptError || "").trim();
    const isPaused = !paystackConnected && String(paystackStatus?.lastAttemptStatus || "").toLowerCase() === "paused";

    const controls = [
      ["Church identity captured", !!church.name, church.joinCode ? `Join code ${church.joinCode}` : ""],
      ["Authorised contact on file", hasContact, "Pastor or church contact details must be present."],
      ["Admin owner exists", hasAdmin, hasAdmin ? `${admins.length} staff/admin record${admins.length === 1 ? "" : "s"}` : "Invite an accountable admin."],
      ["Primary bank account saved", !!primaryAccount, primaryAccount ? `${primaryAccount.bankName || "Bank"} ending ${String(primaryAccount.accountNumber || "").slice(-4) || "----"}` : "Add church bank proof first."],
      ["Bank account verified", bankVerified, primaryAccount?.verifiedAccountName || primaryAccount?.verificationError || "Verify against provider before activation."],
      ["Bank holder matches church", bankHolderMatches, primaryAccount?.verifiedAccountName || primaryAccount?.accountName || "No account holder name"],
      ["Direct settlement provider linked", paystackConnected && hasSubaccount, hasSubaccount ? paystackStatus.subaccountCode : "Connect only after KYB is clean."],
    ];
    controls.forEach(([label, ok, detail]) => el.churchComplianceChecklist.appendChild(createComplianceItem(label, ok, detail)));

    const flags = [];
    if (!church.active) flags.push(["Church disabled", "Keep payments paused while workspace is inactive."]);
    if (!primaryAccount) flags.push(["No settlement bank account", "Add a primary church bank account before activation."]);
    if (primaryAccount && !bankVerified) flags.push(["Bank not verified", primaryAccount.verificationError || "Run provider verification before direct settlement."]);
    if (primaryAccount && !bankHolderMatches) flags.push(["Bank holder mismatch", `${primaryAccount.verifiedAccountName || primaryAccount.accountName || "Account holder"} does not clearly match ${church.name}.`]);
    if (paystackConnected && !providerAccountMatches) flags.push(["Provider account mismatch", `${paystackStatus.accountName || "Provider account"} does not clearly match ${church.name}.`]);
    if (paystackConnected && !hasSubaccount) flags.push(["Provider connected without subaccount", "Direct settlement evidence is incomplete."]);
    if (!hasAdmin) flags.push(["No accountable admin", "Invite an admin before live operations."]);
    if (lastAttemptError) flags.push([isPaused ? "Settlement paused" : "Provider warning", lastAttemptError]);
    if (!flags.length) flags.push(["No active risk flags", "Current data passes the visible compliance checks."]);
    flags.forEach(([label, detail], idx) => {
      el.churchComplianceRiskList.appendChild(createComplianceItem(label, idx === 0 && label === "No active risk flags", detail));
    });

    const ready = !!primaryAccount && bankVerified && bankHolderMatches && hasContact && hasAdmin && church.active && providerAccountMatches;
    const live = ready && paystackConnected && hasSubaccount;
    el.churchComplianceStatus.className = `compliance-status-strip ${live ? "is-ok" : ready ? "is-pending" : "is-attention"}`;
    el.churchComplianceStatus.textContent = live
      ? "Approved for direct settlement"
      : ready
      ? "KYB clean. Provider connection still needs final review."
      : "Settlement must stay paused until the highlighted items are resolved.";
    if (el.pauseChurchSettlementBtn) {
      el.pauseChurchSettlementBtn.disabled = !isSuperOwner() || (!paystackConnected && !hasSubaccount && !paystackStatus?.lastAttemptStatus);
      el.pauseChurchSettlementBtn.textContent = isPaused ? "Settlement paused" : "Pause settlement";
    }
    if (el.pauseNoticeChurchBtn) {
      el.pauseNoticeChurchBtn.hidden = !isPaused;
      el.pauseNoticeChurchBtn.disabled = !isSuperOwner();
    }
    if (el.reviewChurchBankAccountsBtn) el.reviewChurchBankAccountsBtn.disabled = !isSuperOwner();
    if (el.churchComplianceMeta) {
      const providerLabel = paystackConnected ? "Paystack connected" : isPaused ? "Settlement paused" : "Provider not connected";
      el.churchComplianceMeta.textContent = `${providerLabel}. Bank account changes require account-name match and reviewer audit.`;
    }
  }

  function openChurchDetailDialog() {
    const church = state.selectedChurchDetail?.church || selectedChurchById(state.selectedChurchId);
    if (el.churchDetailDialogTitle) {
      el.churchDetailDialogTitle.textContent = church?.name || "Church details";
    }
    if (el.churchDetailDialog && typeof el.churchDetailDialog.showModal === "function" && !el.churchDetailDialog.open) {
      el.churchDetailDialog.showModal();
    }
  }

  async function loadChurchDetail(churchId) {
    if (!churchId) {
      el.churchDetailsMeta.textContent = "Select a church to view details.";
      renderEmpty(el.churchDetailFundsBody, 4, "No church selected.");
      renderEmpty(el.churchDetailAdminsBody, 4, "No church selected.");
      renderEmpty(el.churchDetailTransactionsBody, 5, "No church selected.");
      renderEmpty(el.churchBankAccountsBody, 7, "No church selected.");
      if (el.churchBankAccountsMeta) el.churchBankAccountsMeta.textContent = "Select a church to view bank accounts.";
      renderChurchPaystackSummary(null);
      renderChurchComplianceReview({
        church: null,
        bankAccounts: [],
        paystackStatus: null,
        admins: [],
        detailUnavailable: false,
        unavailableMessage: "No church selected.",
      });
      if (el.editChurchDetailsBtn) el.editChurchDetailsBtn.disabled = true;
      if (el.editChurchBankAccountsBtn) el.editChurchBankAccountsBtn.disabled = true;
      if (el.connectChurchPaystackBtn) el.connectChurchPaystackBtn.disabled = true;
      el.churchAccountantAccessSection?.classList.add("hidden");
      if (el.churchAccountantAccessMeta) el.churchAccountantAccessMeta.textContent = "Select a church to configure access.";
      return;
    }

    renderSkeletonRows(el.churchDetailFundsBody, 4, 3);
    renderSkeletonRows(el.churchDetailAdminsBody, 4, 3);
    renderSkeletonRows(el.churchDetailTransactionsBody, 5, 4);
    renderSkeletonRows(el.churchBankAccountsBody, 7, 2);

    const fallbackChurch = selectedChurchById(churchId) || state.selectedChurchDetail?.church || null;
    const data = await safeSuperOptionalRead(
      () => apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}`),
      createChurchDetailFallback(fallbackChurch)
    );
    state.selectedChurchDetail = data || null;
    const church = data.church || fallbackChurch;
    const growthSubscription = data.churchOperationsSubscription || null;
    const growthStatus = resolveDisplayedGrowthStatus(growthSubscription, church?.operationsSubscriptionStatus);
    const detailUnavailable = data?.unavailable === true;
    const unavailableMessage = String(data?.error || "Advanced church detail is unavailable right now.").trim();

    if (church) {
      if (el.churchDetailDialogTitle) {
        el.churchDetailDialogTitle.textContent = church.name || "Church details";
      }
      const metaParts = [
        church.name || "Church",
        `Join code: ${church.joinCode || "-"}`,
        `Status: ${church.active ? "Active" : "Paused"}`,
      ];
      if (growthStatus) {
        metaParts.push(`Growth: ${growthStatus}`);
      }
      const tierDisplay = church.platformFeeTierDisplay || church.platformFeeTierLabel || "";
      if (tierDisplay) {
        metaParts.push(`Fees: ${tierDisplay}`);
      }
      if (church.messagingTier) {
        const override = church.messagingAllowanceOverride == null ? "" : ` · override ${Number(church.messagingAllowanceOverride).toLocaleString()} units`;
        metaParts.push(`Messaging: ${String(church.messagingTier).replace(/_/g, "+")}${override}`);
      }
      if (detailUnavailable) {
        metaParts.push("Advanced detail unavailable");
      }
      el.churchDetailsMeta.textContent = metaParts.join(" | ");
    } else {
      el.churchDetailsMeta.textContent = detailUnavailable ? unavailableMessage : "Church details loaded.";
    }
    if (el.editChurchDetailsBtn) el.editChurchDetailsBtn.disabled = !church || detailUnavailable || !isSuperOwner();
    if (el.editChurchBankAccountsBtn) el.editChurchBankAccountsBtn.disabled = !church || detailUnavailable || !isSuperOwner();

    const funds = Array.isArray(data.funds) ? data.funds : [];
    if (!funds.length) {
      renderEmpty(el.churchDetailFundsBody, 4, detailUnavailable ? unavailableMessage : "No funds found for this church.");
    } else {
      renderRowsWithFragment(
        el.churchDetailFundsBody,
        funds.map((fund) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(fund.name || "-"));
          tr.appendChild(createTableCell(fund.code || "-"));
          tr.appendChild(createTableCellWithBadge(fund.active ? "active" : "inactive", fund.active ? "Active" : "Disabled"));
          tr.appendChild(createTableCell(formatDate(fund.createdAt)));
          return tr;
        })
      );
    }

    const paystackStatus = data?.paystackStatus && typeof data.paystackStatus === "object" ? data.paystackStatus : null;
    const bankAccounts = Array.isArray(data.bankAccounts) ? data.bankAccounts : [];
    const paystackBankCandidates = Array.isArray(paystackStatus?.bankAccountCandidates)
      ? paystackStatus.bankAccountCandidates
      : [];
    const paystackSettlementRows = [];
    if (paystackStatus?.connected || paystackStatus?.accountName || paystackStatus?.accountLast4 || paystackStatus?.settlementBank) {
      paystackSettlementRows.push({
        bankName: paystackStatus?.settlementBank || "Paystack settlement",
        accountName: paystackStatus?.accountName || "Paystack subaccount",
        accountNumber: paystackStatus?.accountLast4 ? `Ending ${paystackStatus.accountLast4}` : "-",
        branchCode: paystackStatus?.subaccountCode || "-",
        accountType: paystackStatus?.connected ? "Paystack connected" : "Paystack pending",
        isPrimary: true,
        source: "paystack",
      });
    } else if (paystackBankCandidates.length) {
      paystackBankCandidates.forEach((candidate, idx) => {
        paystackSettlementRows.push({
          bankName: candidate.bankName || "Saved setup bank",
          accountName: candidate.accountName || "-",
          accountNumber: candidate.accountLast4 ? `Ending ${candidate.accountLast4}` : "-",
          branchCode: "-",
          accountType: "Setup bank details",
          isPrimary: idx === 0,
          source: "setup",
        });
      });
    }
    const visibleBankAccounts = bankAccounts.length ? bankAccounts : paystackSettlementRows;
    renderChurchPaystackSummary(paystackStatus);
    if (el.connectChurchPaystackBtn) {
      const primaryBankAccount = bankAccounts.find((acct) => acct?.isPrimary) || bankAccounts[0] || null;
      const primaryVerificationStatus = String(primaryBankAccount?.verificationStatus || "pending").toLowerCase();
      const primaryBankVerified = primaryVerificationStatus === "verified";
      const canConnectPaystack = !!church && !detailUnavailable && isSuperOwner() && !!primaryBankAccount;
      el.connectChurchPaystackBtn.disabled = !canConnectPaystack;
      el.connectChurchPaystackBtn.textContent = paystackStatus?.connected
        ? "Update Paystack"
        : primaryBankAccount && !primaryBankVerified
          ? "Verify & Connect Paystack"
          : "Connect Paystack";
      el.connectChurchPaystackBtn.title = canConnectPaystack
        ? primaryBankVerified
          ? "Create or update the Paystack subaccount from the primary saved bank account."
          : "Verify the primary saved bank account, then connect the Paystack subaccount."
        : isSuperOwner()
          ? "Add a primary bank account first."
          : "Only Super Owner can connect Paystack settlement.";
    }
    if (el.churchBankAccountsMeta) {
      if (bankAccounts.length) {
        const paystackNote = paystackStatus?.connected
          ? ` Paystack connected${paystackStatus?.accountLast4 ? ` · account ending ${paystackStatus.accountLast4}` : ""}.`
          : "";
        el.churchBankAccountsMeta.textContent = `${bankAccounts.length} bank account${bankAccounts.length === 1 ? "" : "s"} on file.${paystackNote}`;
      } else if (paystackSettlementRows.length) {
        el.churchBankAccountsMeta.textContent = paystackStatus?.connected
          ? `Paystack settlement connected${paystackStatus?.accountLast4 ? ` · account ending ${paystackStatus.accountLast4}` : ""}.`
          : "Banking details are available from setup but Paystack is not fully connected yet.";
      } else {
        el.churchBankAccountsMeta.textContent = detailUnavailable ? unavailableMessage : "No bank or Paystack settlement details saved yet.";
      }
    }
    if (!visibleBankAccounts.length) {
      renderEmpty(el.churchBankAccountsBody, 7, detailUnavailable ? unavailableMessage : "No bank or Paystack settlement details found for this church.");
    } else {
      renderRowsWithFragment(
        el.churchBankAccountsBody,
        visibleBankAccounts.map((acct) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(acct.bankName || "-"));
          tr.appendChild(createTableCell(acct.accountName || "-"));
          tr.appendChild(createTableCell(acct.accountNumber || "-"));
          tr.appendChild(createTableCell(acct.branchCode || "-"));
          tr.appendChild(createTableCell(acct.accountType || "-"));
          const verificationStatus = String(acct.verificationStatus || "").toLowerCase();
          const verified = verificationStatus === "verified";
          const mismatch = verificationStatus === "name_mismatch";
          const verificationLabel = acct.verifiedAccountName
            ? `${acct.verifiedAccountName} (${String(acct.verificationStatus || "pending").replace(/_/g, " ")})`
            : acct.verificationError || String(acct.verificationStatus || "pending").replace(/_/g, " ");
          tr.appendChild(createTableCellWithBadge(verified ? "active" : mismatch ? "inactive" : "pending", verificationLabel));
          const actionTd = document.createElement("td");
          const verifyBtn = createDatasetButton("Verify", { bankAction: "verify-saved", id: acct.id || "" }, "btn ghost", !acct.id || !isSuperOwner());
          actionTd.appendChild(verifyBtn);
          tr.appendChild(actionTd);
          return tr;
        })
      );
    }

    const admins = Array.isArray(data.admins) ? data.admins : [];
    renderChurchComplianceReview({
      church,
      bankAccounts,
      paystackStatus,
      admins,
      detailUnavailable,
      unavailableMessage,
    });
    if (!admins.length) {
      renderEmpty(el.churchDetailAdminsBody, 4, detailUnavailable ? unavailableMessage : "No church admins found.");
    } else {
      renderRowsWithFragment(
        el.churchDetailAdminsBody,
        admins.map((member) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(member.fullName || "-"));
          tr.appendChild(createTableCell(member.phone || "-"));
          tr.appendChild(createTableCell(member.email || "-"));
          tr.appendChild(
            createTableCellWithBadge(
              member.role === "super" ? "pending" : "active",
              String(member.role || "member").toUpperCase()
            )
          );
          return tr;
        })
      );
    }

    const portalSettings = church?.adminPortalSettings && typeof church.adminPortalSettings === "object" ? church.adminPortalSettings : {};
    const configuredTabs = portalSettings?.accountantTabs || [];
    if (Object.keys(portalSettings).length || !detailUnavailable) {
      el.churchAccountantAccessSection?.classList.remove("hidden");
      setChurchAccountantTabsInUi(configuredTabs);
      if (el.churchAccountantAccessMeta) {
        const normalized = normalizeAccountantTabs(configuredTabs);
        el.churchAccountantAccessMeta.textContent = normalized.length
          ? "Accountant access is customized for this church."
          : "Using default accountant tabs (dashboard, transactions, statements). Save to override.";
      }
    } else {
      el.churchAccountantAccessSection?.classList.add("hidden");
      if (el.churchAccountantAccessMeta) {
        el.churchAccountantAccessMeta.textContent = unavailableMessage;
      }
    }

    const txs = Array.isArray(data.transactions) ? data.transactions : [];
    const totalProcessed = txs.reduce((sum, tx) => sum + Number(tx?.amountGross || tx?.amount || 0), 0);
    const lastActivityAt = pickLatestTimestamp([
      txs[0]?.createdAt,
      admins[0]?.createdAt,
      bankAccounts[0]?.updatedAt,
      growthSubscription?.currentPeriodEnd,
      growthSubscription?.startedAt,
      church?.createdAt,
    ]);
    if (el.churchDetailGrowthStatus) el.churchDetailGrowthStatus.textContent = growthStatus || "-";
    if (el.churchDetailPlatformFeeTier) {
      el.churchDetailPlatformFeeTier.textContent = church?.platformFeeTierDisplay || church?.platformFeeTierLabel || "Starter";
    }
    if (el.churchDetailProcessedTotal) el.churchDetailProcessedTotal.textContent = formatMoney(totalProcessed);
    if (el.churchDetailRecentTxCount) el.churchDetailRecentTxCount.textContent = formatCount(txs.length);
    if (el.churchDetailStaffCount) el.churchDetailStaffCount.textContent = formatCount(admins.length);
    if (el.churchDetailFundsCount) el.churchDetailFundsCount.textContent = formatCount(funds.length);
    if (el.churchDetailLastActivity) el.churchDetailLastActivity.textContent = lastActivityAt ? formatDate(lastActivityAt) : "-";
    if (el.inviteChurchAdminBtn) el.inviteChurchAdminBtn.disabled = !church;
    if (el.startChurchGrowthTrialBtn) {
      el.startChurchGrowthTrialBtn.disabled = !church || growthStatus === "ACTIVE" || growthStatus === "TRIAL";
      el.startChurchGrowthTrialBtn.textContent = growthStatus === "TRIAL" ? "Growth trial active" : "Start 30-day trial";
    }
    const anchorTrialActive = growthStatus === "TRIAL" && String(growthSubscription?.note || "").toLowerCase().includes("anchor church");
    if (el.grantChurchAnchorTrialBtn) {
      el.grantChurchAnchorTrialBtn.disabled = !church || !isSuperOwner();
      el.grantChurchAnchorTrialBtn.textContent = anchorTrialActive ? "Reset 6-month Anchor trial" : "Grant 6-month Anchor trial";
    }
    if (el.grantChurchPlusDiscountBtn) {
      const discountActive = Boolean(growthSubscription?.priceOverrideActive);
      el.grantChurchPlusDiscountBtn.disabled = !church;
      el.grantChurchPlusDiscountBtn.textContent = discountActive ? "Church+ R499 active" : "Church+ R499 discount";
    }
    if (el.markChurchGrowthPastDueBtn) {
      el.markChurchGrowthPastDueBtn.disabled = !church;
      el.markChurchGrowthPastDueBtn.textContent = "Start 30-day grace";
    }
    if (el.cancelChurchGrowthBtn) el.cancelChurchGrowthBtn.disabled = !church;
    if (el.churchGrowthActionMeta) {
      const discountActive = Boolean(growthSubscription?.priceOverrideActive);
      const discountPrice = Number(growthSubscription?.priceCents || 0) > 0 ? formatMoney(Number(growthSubscription.priceCents) / 100) : "R 499.00";
      const discountUntil = growthSubscription?.priceOverrideEndsAt ? ` until ${formatDate(growthSubscription.priceOverrideEndsAt)}` : "";
      const actionHint = discountActive
        ? `Church+ discount active at ${discountPrice}/month${discountUntil}.`
        : detailUnavailable
        ? `${unavailableMessage} Core Growth actions are still available.`
        : growthStatus === "ACTIVE"
        ? "Growth is active. Use manual actions only for intervention or support."
        : anchorTrialActive
        ? `Anchor church trial is active${growthSubscription?.trialEndsAt || growthSubscription?.currentPeriodEnd ? ` until ${formatDate(growthSubscription.trialEndsAt || growthSubscription.currentPeriodEnd)}` : ""}.`
        : growthStatus === "TRIAL"
        ? "This church is currently on a 30-day Growth trial."
        : growthStatus === "GRACE"
        ? "This church is inside the Growth grace window. Update billing before access locks."
        : ["PAST_DUE", "CANCELLED"].includes(growthStatus)
        ? "This church needs subscription intervention before Growth can continue."
        : "Invite admins, confirm setup, and start a 30-day Growth trial.";
      el.churchGrowthActionMeta.textContent = growthSubscription?.pastDueAt && ["PAST_DUE", "GRACE", "INACTIVE"].includes(growthStatus)
        ? ["Subscription payment failed.", growthSubscription.renewalLastRetryError || "Payment was not completed.", growthSubscription.renewalNextRetryAt ? `Next retry: ${formatDate(growthSubscription.renewalNextRetryAt)}.` : "No further automatic retry scheduled.", growthSubscription.graceEndsAt ? `Grace ends: ${formatDate(growthSubscription.graceEndsAt)}.` : ""].filter(Boolean).join(" ")
        : actionHint;
    }
    if (!txs.length) {
      renderEmpty(el.churchDetailTransactionsBody, 5, detailUnavailable ? unavailableMessage : "No transactions for this church yet.");
    } else {
      renderRowsWithFragment(
        el.churchDetailTransactionsBody,
        txs.slice(0, 50).map((tx) => {
          const tr = document.createElement("tr");
          const status = String(tx.status || "PAID").toUpperCase();
          tr.appendChild(createTableCell(tx.reference || "-"));
          tr.appendChild(createTableCell(formatMoney(tx.amount)));
          tr.appendChild(createTableCell(transactionFundLabel(tx)));
          tr.appendChild(createTableCellWithBadge(statusBadgeClass(status), status));
          tr.appendChild(createTableCell(formatDate(tx.createdAt)));
          return tr;
        })
      );
    }

    state.selectedChurchId = churchId;
    if (state.currentTab === "churches") {
      const path = tabToPath("churches", churchId);
      if (window.location.pathname !== path) {
        window.history.pushState({ tab: "churches", churchId }, "", path);
      }
    }
  }

  async function toggleChurchStatus(churchId, currentlyActive) {
    const row = selectedChurchById(churchId);
    const willActivate = !currentlyActive;
    const confirmed = await confirmAction({
      title: willActivate ? "Enable church" : "Pause church",
      body: `${willActivate ? "Enable" : "Pause"} church${row?.name ? ` "${row.name}"` : ""}?`,
      okLabel: willActivate ? "Enable church" : "Pause church",
      okVariant: "primary",
    });
    if (!confirmed) return;

    await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}`, {
      method: "PATCH",
      body: { active: willActivate },
    });
    toast(`Church ${willActivate ? "enabled" : "paused"}`, "success");
    await loadChurches();
    if (state.selectedChurchId === churchId) {
      await loadChurchDetail(churchId);
    }
  }

  async function updateChurchGrowthStatus(churchId, status, options = {}) {
    const normalizedStatus = String(status || "").trim().toUpperCase();
    if (!churchId) {
      toast("Select a church first", "error");
      return;
    }
    const confirmed = await confirmAction({
      title: options.title || "Update Growth status",
      body: options.body || "Apply this Growth change?",
      okLabel: options.okLabel || "Continue",
      okVariant: options.okVariant || "primary",
    });
    if (!confirmed) return;

    await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}/operations-subscription`, {
      method: "PATCH",
      body: {
        status: normalizedStatus,
        note: options.note || null,
      },
    });
    toast(options.successMessage || "Growth status updated", "success");
    await loadChurches();
    if (state.selectedChurchId === churchId) {
      await loadChurchDetail(churchId);
    }
  }

  async function startChurchGrowthTrial(churchId, options = {}) {
    if (!churchId) {
      toast("Select a church first", "error");
      return;
    }
    const confirmed = await confirmAction({
      title: options.title || "Activate Growth trial",
      body: options.body || "Start a 30-day Growth trial for this church?",
      okLabel: options.okLabel || "Activate trial",
      okVariant: options.okVariant || "primary",
    });
    if (!confirmed) return;

    await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}/operations-subscription/trial`, {
      method: "POST",
      body: options.requestBody || {},
    });
    toast(options.successMessage || "30-day Growth trial started", "success");
    await loadChurches();
    if (state.selectedChurchId === churchId) {
      await loadChurchDetail(churchId);
    }
  }

  async function grantChurchPlusDiscount(churchId, options = {}) {
    if (!churchId) {
      toast("Select a church first", "error");
      return;
    }
    const church = selectedChurchById(churchId);
    const confirmed = await confirmAction({
      title: options.title || "Grant Church+ discount",
      body:
        options.body ||
        `Grant Church+ at R499/month for 6 months${church?.name ? ` to "${church.name}"` : ""}?\n\n` +
          "This creates a subscription price override for the next six billing cycles.",
      okLabel: options.okLabel || "Grant discount",
      okVariant: options.okVariant || "primary",
    });
    if (!confirmed) return;

    await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}/operations-subscription/discount`, {
      method: "POST",
      body: {
        planCode: "CHURCH_PLUS_MONTHLY",
        priceCents: 49900,
        months: 6,
        cycleLimit: 6,
        note: options.note || "Church+ launch discount: R499/month for 6 months.",
      },
    });
    toast(options.successMessage || "Church+ R499 discount saved", "success");
    await loadChurches();
    if (state.selectedChurchId === churchId) {
      await loadChurchDetail(churchId);
    }
  }

  async function deleteOnboardingRequest(requestId) {
    if (!requestId) {
      toast("Select an onboarding request first", "error");
      return;
    }

    const row = state.onboardingRows.find((r) => r && r.id === requestId) || null;
    const status = String(row?.verificationStatus || "").toLowerCase();
    if (status !== "rejected") {
      toast("Only rejected onboarding requests can be deleted", "error");
      return;
    }

    const label = row?.churchName ? `"${row.churchName}"` : requestId;
    const confirmed = await confirmAction({
      title: "Delete onboarding request",
      body: `Delete rejected onboarding request ${label}?\n\nThis cannot be undone.`,
      okLabel: "Delete request",
      okVariant: "danger",
    });
    if (!confirmed) return;

    await apiRequest(`/api/super/church-onboarding/${encodeURIComponent(requestId)}?confirm=${encodeURIComponent(requestId)}`, {
      method: "DELETE",
    });

    toast("Onboarding request deleted", "success");
    if (state.selectedOnboardingId === requestId) {
      state.selectedOnboardingId = "";
      if (el.onboardingDetailsMeta) el.onboardingDetailsMeta.textContent = "Select a request to view details.";
      if (el.onboardingDetailsChurch) el.onboardingDetailsChurch.replaceChildren();
      if (el.onboardingDetailsAdmin) el.onboardingDetailsAdmin.replaceChildren();
      if (el.onboardingReviewNoteInput) el.onboardingReviewNoteInput.value = "";
      if (el.onboardingActionMeta) el.onboardingActionMeta.textContent = "Approval creates/promotes the church admin account.";
    }

    await loadOnboardingRequests();
    await refreshOnboardingPendingBadge();
  }

  async function deleteChurch(churchId) {
    const row = selectedChurchById(churchId);
    if (!row) {
      toast("Church not found in current list", "error");
      return;
    }
    if (row.active) {
      toast("Disable the church before deleting it", "error");
      return;
    }

    const confirmed = await confirmAction({
      title: "Delete church",
      body:
        `Permanently delete church "${row.name || row.joinCode || churchId}"?\n\n` +
        `This can only succeed if the church has no transaction/payment history.\nIf it has history, please keep it disabled instead.`,
      okLabel: "Delete church",
      okVariant: "danger",
    });
    if (!confirmed) return;

    try {
      await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}`, { method: "DELETE" });
      toast("Church deleted", "success");

      if (state.selectedChurchId === churchId) {
        state.selectedChurchId = "";
        if (el.churchDetailsMeta) el.churchDetailsMeta.textContent = "Select a church to view details.";
        renderEmpty(el.churchDetailFundsBody, 4, "Select a church to view funds.");
        renderEmpty(el.churchDetailAdminsBody, 4, "Select a church to view admins.");
        renderEmpty(el.churchDetailTransactionsBody, 5, "Select a church to view transactions.");
      }

      await loadChurches();
    } catch (err) {
      if (err?.status === 409) {
        const typed = await promptAction({
          title: "Purge church data",
          body:
            `Delete failed: ${err?.message || "This church has history."}\n\n` +
            `If this church is TEST DATA and you want to permanently purge ALL its data (members, funds, payments, transactions), type PURGE below.\n\n` +
            `This requires DATA_PURGE_ENABLED=true on the server.`,
          label: "Type PURGE to continue",
          placeholder: "PURGE",
          okLabel: "Purge church",
          okVariant: "danger",
        });
        if (String(typed || "").trim().toUpperCase() === "PURGE") {
          try {
            await apiRequest(
              `/api/super/churches/${encodeURIComponent(churchId)}/purge?confirm=${encodeURIComponent(churchId)}`,
              { method: "DELETE" }
            );
            toast("Church purged permanently", "success");

            if (state.selectedChurchId === churchId) {
              state.selectedChurchId = "";
              if (el.churchDetailsMeta) el.churchDetailsMeta.textContent = "Select a church to view details.";
              renderEmpty(el.churchDetailFundsBody, 4, "Select a church to view funds.");
              renderEmpty(el.churchDetailAdminsBody, 4, "Select a church to view admins.");
              renderEmpty(el.churchDetailTransactionsBody, 5, "Select a church to view transactions.");
            }

            await loadChurches();
            return;
          } catch (purgeErr) {
            toast(purgeErr?.message || "Purge failed", "error");
            return;
          }
        }
      }
      toast(err?.message || "Delete failed", "error");
    }
  }

  function onboardingBadgeClass(status) {
    const normalized = String(status || "").toLowerCase();
    if (normalized === "approved") return "active";
    if (normalized === "rejected") return "failed";
    return "pending";
  }

  function onboardingStatusText(status) {
    const normalized = String(status || "").toLowerCase();
    if (!normalized) return "PENDING";
    return normalized.toUpperCase();
  }

  function sanitizePendingCount(value) {
    const numeric = Number(value);
    if (!Number.isFinite(numeric) || numeric < 0) return 0;
    return Math.floor(numeric);
  }

  function renderOnboardingPendingBadge(count) {
    if (!el.onboardingPendingBadge) return;
    const pendingCount = sanitizePendingCount(count);
    const label =
      pendingCount === 1 ? "1 pending onboarding request" : `${pendingCount} pending onboarding requests`;

    el.onboardingPendingBadge.textContent = pendingCount > 99 ? "99+" : String(pendingCount);
    el.onboardingPendingBadge.classList.toggle("hidden", pendingCount <= 0);
    el.onboardingPendingBadge.setAttribute("title", label);

    const onboardingNav = el.navTabs?.querySelector(".nav-link[data-tab='onboarding']");
    if (onboardingNav) {
      onboardingNav.setAttribute("aria-label", pendingCount > 0 ? `Onboarding, ${label}` : "Onboarding");
    }
  }

  async function refreshOnboardingPendingBadge(options = {}) {
    const fallbackCount = options.pendingCount;
    if (Number.isFinite(Number(fallbackCount))) {
      renderOnboardingPendingBadge(fallbackCount);
      return;
    }

    try {
      const data = await apiRequest(
        "/api/super/church-onboarding" +
          buildQuery({
            status: "pending",
            limit: 1,
            offset: 0,
          })
      );
      const pendingCount = Number(data?.meta?.count ?? data?.requests?.length ?? 0);
      renderOnboardingPendingBadge(pendingCount);
    } catch (err) {
      console.error("[super/onboarding-badge] load error", err?.message || err, err?.stack);
    }
  }

  function currentOnboardingFilters() {
    return {
      status: el.onboardingStatusSelect?.value || "",
      search: el.onboardingSearchInput?.value || "",
      limit: Math.max(1, Math.min(200, Number(el.onboardingLimitInput?.value || 50))),
      offset: 0,
    };
  }

  function findOnboardingRequest(requestId) {
    return state.onboardingRows.find((item) => item.id === requestId) || null;
  }

  function renderOnboardingDetailPlaceholder(message) {
    if (el.onboardingDetailsMeta) el.onboardingDetailsMeta.textContent = message || "Select a request to view details.";
    if (el.onboardingDetailsChurch) {
      const line = document.createElement("p");
      line.className = "meta-line";
      line.textContent = message || "No request selected.";
      el.onboardingDetailsChurch.replaceChildren(line);
    }
    if (el.onboardingDetailsAdmin) {
      const line = document.createElement("p");
      line.className = "meta-line";
      line.textContent = message || "No request selected.";
      el.onboardingDetailsAdmin.replaceChildren(line);
    }
    if (el.onboardingActionMeta) {
      el.onboardingActionMeta.textContent = "Approval creates/promotes the church admin account.";
    }
    if (el.onboardingReviewNoteInput) {
      el.onboardingReviewNoteInput.value = "";
    }
    if (el.onboardingDownloadCipcBtn) el.onboardingDownloadCipcBtn.disabled = true;
    if (el.onboardingDownloadRepresentativeIdBtn) el.onboardingDownloadRepresentativeIdBtn.disabled = true;
    if (el.onboardingDownloadProofOfAddressBtn) el.onboardingDownloadProofOfAddressBtn.disabled = true;
    if (el.onboardingDownloadRepresentativeAuthorizationBtn) el.onboardingDownloadRepresentativeAuthorizationBtn.disabled = true;
    if (el.onboardingDownloadBankBtn) el.onboardingDownloadBankBtn.disabled = true;
    if (el.onboardingEditBtn) el.onboardingEditBtn.disabled = true;
    if (el.onboardingReplaceCipcBtn) el.onboardingReplaceCipcBtn.disabled = true;
    if (el.onboardingReplaceRepresentativeIdBtn) el.onboardingReplaceRepresentativeIdBtn.disabled = true;
    if (el.onboardingReplaceProofOfAddressBtn) el.onboardingReplaceProofOfAddressBtn.disabled = true;
    if (el.onboardingReplaceRepresentativeAuthorizationBtn) el.onboardingReplaceRepresentativeAuthorizationBtn.disabled = true;
    if (el.onboardingReplaceBankBtn) el.onboardingReplaceBankBtn.disabled = true;
    if (el.onboardingConfirmBankProofBtn) el.onboardingConfirmBankProofBtn.disabled = true;
    if (el.onboardingApproveBtn) el.onboardingApproveBtn.disabled = true;
    if (el.onboardingRejectBtn) el.onboardingRejectBtn.disabled = true;
    if (el.onboardingPauseChurchBtn) {
      el.onboardingPauseChurchBtn.disabled = true;
      el.onboardingPauseChurchBtn.textContent = "Pause church";
    }
    if (el.onboardingDeleteBtn) el.onboardingDeleteBtn.disabled = true;
    syncOnboardingDetailDialog();
  }

  function syncOnboardingDetailDialog() {
    if (!el.onboardingDetailDialog) return;
    const request = state.selectedOnboardingDetail;
    const churchName = request?.currentChurch?.name || request?.churchName || "Request detail";
    if (el.onboardingDetailDialogTitle) el.onboardingDetailDialogTitle.textContent = churchName;
  }

  function openOnboardingDetailDialog() {
    syncOnboardingDetailDialog();
    if (el.onboardingDetailDialog && typeof el.onboardingDetailDialog.showModal === "function") {
      el.onboardingDetailDialog.showModal();
      return;
    }
    toast("Request details loaded.", "success");
  }

  async function loadAndOpenOnboardingDetail(requestId) {
    await loadOnboardingDetail(requestId);
    openOnboardingDetailDialog();
  }

  function renderOnboardingDetail(request) {
    if (!request) {
      renderOnboardingDetailPlaceholder("Select a request to view details.");
      return;
    }

    const status = onboardingStatusText(request.verificationStatus);
    const verifiedEmail = request.adminEmailVerified ? "Yes - ready for approval" : "No - ask church admin to verify first";
    const cipcName = request.cipcFilename || "-";
    const representativeIdName = request.representativeIdFilename || "-";
    const proofOfAddressName = request.proofOfAddressFilename || "-";
    const representativeAuthorizationName = request.representativeAuthorizationFilename || "-";
    const bankName = request.bankConfirmationFilename || "-";
    const cipcBytes = request.cipcBytes ? ` (${formatBytes(request.cipcBytes)})` : "";
    const representativeIdBytes = request.representativeIdBytes ? ` (${formatBytes(request.representativeIdBytes)})` : "";
    const proofOfAddressBytes = request.proofOfAddressBytes ? ` (${formatBytes(request.proofOfAddressBytes)})` : "";
    const representativeAuthorizationBytes = request.representativeAuthorizationBytes
      ? ` (${formatBytes(request.representativeAuthorizationBytes)})`
      : "";
    const bankBytes = request.bankConfirmationBytes ? ` (${formatBytes(request.bankConfirmationBytes)})` : "";
    const representativeAuthorityLabel =
      request.representativeAuthorityType === "listed_on_registration"
        ? "Listed on registration documents"
        : request.representativeAuthorityType === "authorized_by_resolution"
          ? "Authorized by church resolution"
          : "-";
    const bankProofFreshness = request.bankProofFreshnessConfirmedAt
      ? `Confirmed ${formatDate(request.bankProofFreshnessConfirmedAt)}`
      : "Not confirmed";
    const currentNote = String(request.verificationNote || "");
    const bankAccounts = Array.isArray(request.bankAccounts) ? request.bankAccounts : [];
    const directSettlementRequested = bankAccounts.length > 0;
    const bankProofFreshnessReady = !!request.bankProofFreshnessConfirmedAt;
    const hasRepresentativeId = !!request.representativeIdFilename || Number(request.representativeIdBytes || 0) > 0;
    const hasProofOfAddress = !!request.proofOfAddressFilename || Number(request.proofOfAddressBytes || 0) > 0;
    const hasRepresentativeAuthorization =
      !!request.representativeAuthorizationFilename || Number(request.representativeAuthorizationBytes || 0) > 0;
    const representativeAuthorityReady =
      !!request.representativeAuthorityType &&
      !!request.representativeAuthorityConfirmedAt &&
      (request.representativeAuthorityType !== "authorized_by_resolution" || hasRepresentativeAuthorization);
    const complianceDocumentsReady = hasRepresentativeId && hasProofOfAddress;
    const launchFunds = Array.isArray(request.launchFunds) && request.launchFunds.length
      ? request.launchFunds.join(", ")
      : "general, tithe";
    const subscriptionPlan = request.subscriptionPlanLabel ||
      (request.subscriptionPlanCode === "STARTER_FREE"
        ? "Starter Free"
        : request.subscriptionPlanCode === "GROWTH_ANNUAL"
          ? "Growth Annual"
          : request.subscriptionPlanCode === "CHURCH_PLUS_MONTHLY"
            ? "Church+ Monthly"
            : request.subscriptionPlanCode === "CHURCH_PLUS_ANNUAL"
              ? "Church+ Annual"
              : "Growth Monthly");
    const churchSize = request.churchSizeCategoryLabel ||
      (request.churchSizeCategory === "0_99"
        ? "0-99 people (including children)"
        : request.churchSizeCategory === "100_499"
          ? "100-499 people"
          : request.churchSizeCategory === "500_PLUS"
            ? "500+ people"
            : "-");
    const currentChurch = request.currentChurch && typeof request.currentChurch === "object" ? request.currentChurch : null;
    const currentPaystackStatus =
      request.currentPaystackStatus && typeof request.currentPaystackStatus === "object"
        ? request.currentPaystackStatus
        : null;
    const currentAdmins = Array.isArray(request.currentAdmins) ? request.currentAdmins : [];
    const currentBankAccounts = Array.isArray(request.currentBankAccounts) ? request.currentBankAccounts : [];

    if (el.onboardingDetailsMeta) {
      el.onboardingDetailsMeta.textContent =
        `${currentChurch?.name || request.churchName || "-"} | ${status} | submitted ${formatDate(request.createdAt)}`;
    }

    if (el.onboardingDetailsChurch) {
      const churchFragment = document.createDocumentFragment();
      const appendMetaRow = (container, label, value) => {
        const row = document.createElement("p");
        row.className = "meta-line onboarding-detail-row";
        const labelNode = document.createElement("span");
        labelNode.className = "onboarding-detail-label";
        labelNode.textContent = label;
        const valueNode = document.createElement("span");
        valueNode.className = "onboarding-detail-value";
        valueNode.textContent = value || "-";
        row.append(labelNode, valueNode);
        container.appendChild(row);
      };
      const createHistorySection = () => {
        const details = document.createElement("details");
        details.className = "onboarding-history";
        const summary = document.createElement("summary");
        summary.textContent = "Historical onboarding snapshot";
        const body = document.createElement("div");
        body.className = "meta-stack meta-stack-sm";
        details.append(summary, body);
        return { details, body };
      };
      let churchHistory = null;
      let churchOriginalTarget = churchFragment;
      if (currentChurch) {
        appendMetaRow(churchFragment, "Current live church", currentChurch.name || "-");
        appendMetaRow(churchFragment, "Current join code", currentChurch.joinCode || "-");
        appendMetaRow(churchFragment, "Current address", [currentChurch.addressLine1, currentChurch.addressLine2].filter(Boolean).join(", ") || "-");
        appendMetaRow(
          churchFragment,
          "Current city / province",
          [currentChurch.city, currentChurch.province, currentChurch.postalCode].filter(Boolean).join(", ") || "-"
        );
        appendMetaRow(churchFragment, "Current contact", currentChurch.contactName || "-");
        appendMetaRow(churchFragment, "Current contact phone", currentChurch.contactPhone || "-");
        appendMetaRow(churchFragment, "Current contact email", currentChurch.contactEmail || "-");
        appendMetaRow(churchFragment, "Current pastor", currentChurch.pastorFullName || "-");
        appendMetaRow(churchFragment, "Current pastor phone", currentChurch.pastorPhone || "-");
        appendMetaRow(churchFragment, "Current pastor email", currentChurch.pastorEmail || "-");
        appendMetaRow(
          churchFragment,
          "Current fee tier",
          currentChurch.platformFeeTierDisplay ||
            currentChurch.platformFeeTierLabel ||
            String(currentChurch.platformFeeTier || "Starter").replace(/_/g, "+")
        );
        appendMetaRow(
          churchFragment,
          "Current messaging tier",
          [
            String(currentChurch.messagingTier || "STARTER").replace(/_/g, "+"),
            currentChurch.messagingAllowanceOverride == null
              ? ""
              : `override ${Number(currentChurch.messagingAllowanceOverride).toLocaleString()} units`,
          ].filter(Boolean).join(" | ")
        );
        if (currentPaystackStatus) {
          const paystackParts = [
            currentPaystackStatus.connected ? "Connected" : "Not connected",
            currentPaystackStatus.subaccountCode ? `Subaccount: ${currentPaystackStatus.subaccountCode}` : "",
            currentPaystackStatus.settlementBank ? `Bank: ${currentPaystackStatus.settlementBank}` : "",
            currentPaystackStatus.accountName ? `Account: ${currentPaystackStatus.accountName}` : "",
            currentPaystackStatus.accountLast4 ? `•••• ${currentPaystackStatus.accountLast4}` : "",
            currentPaystackStatus.lastAttemptError ? `Error: ${currentPaystackStatus.lastAttemptError}` : "",
          ].filter(Boolean);
          appendMetaRow(churchFragment, "Current Paystack", paystackParts.join(" | ") || "-");
        }
        appendMetaRow(churchFragment, "Current status", currentChurch.active === false ? "Paused" : "Active");
        if (currentBankAccounts.length) {
          currentBankAccounts.forEach((acct, idx) => {
            const labelParts = [
              acct.bankName ? String(acct.bankName) : "",
              acct.accountName ? String(acct.accountName) : "",
              acct.accountNumber ? `•••• ${String(acct.accountNumber).slice(-4)}` : "",
              acct.branchCode ? `Branch: ${String(acct.branchCode)}` : "",
              acct.accountType ? `Type: ${String(acct.accountType)}` : "",
            ].filter(Boolean);
            const suffix = acct.isPrimary ? " (primary)" : "";
            appendMetaRow(churchFragment, `Current account ${idx + 1}`, `${labelParts.join(" | ")}${suffix}`);
          });
        }
        churchHistory = createHistorySection();
        churchOriginalTarget = churchHistory.body;
      }
      appendMetaRow(churchOriginalTarget, "Name", request.churchName || "-");
      appendMetaRow(churchOriginalTarget, "Original requested join code", request.requestedJoinCode || "-");
      appendMetaRow(churchOriginalTarget, "Address", [request.churchAddressLine1, request.churchAddressLine2].filter(Boolean).join(", ") || "-");
      appendMetaRow(
        churchOriginalTarget,
        "City / province",
        [request.churchCity, request.churchProvince, request.churchPostalCode].filter(Boolean).join(", ") || "-"
      );
      appendMetaRow(churchOriginalTarget, "Country", request.churchCountry || "-");
      appendMetaRow(churchOriginalTarget, "Church contact", request.churchContactName || "-");
      appendMetaRow(churchOriginalTarget, "Church contact phone", request.churchContactPhone || "-");
      appendMetaRow(churchOriginalTarget, "Church contact email", request.churchContactEmail || "-");
      appendMetaRow(churchOriginalTarget, "Pastor", request.pastorFullName || "-");
      appendMetaRow(churchOriginalTarget, "Pastor phone", request.pastorPhone || "-");
      appendMetaRow(churchOriginalTarget, "Pastor email", request.pastorEmail || "-");
      appendMetaRow(churchOriginalTarget, "Approved church ID", request.approvedChurchId || "-");
      appendMetaRow(churchOriginalTarget, "Church size", churchSize);
      appendMetaRow(churchOriginalTarget, "Selected plan", subscriptionPlan);
      appendMetaRow(churchOriginalTarget, "Launch funds", launchFunds);
      appendMetaRow(
        churchOriginalTarget,
        "Payment setup",
        bankAccounts.length
          ? "Direct settlement requested - connect/verify Paystack after approval"
          : request["pay" + "fastConnectRequested"]
            ? "Payment activation requested"
            : "Not requested"
      );
      if (bankAccounts.length) {
        bankAccounts.forEach((acct, idx) => {
          const labelParts = [
            acct.bankName ? String(acct.bankName) : "",
            acct.accountName ? String(acct.accountName) : "",
            acct.accountNumber ? String(acct.accountNumber) : "",
            acct.branchCode ? `Bank code: ${String(acct.branchCode)}` : "",
            acct.accountType ? `Type: ${String(acct.accountType)}` : "",
            acct.verificationStatus ? `Verification: ${String(acct.verificationStatus).replace(/_/g, " ")}` : "",
            acct.verifiedAccountName ? `Bank returned: ${String(acct.verifiedAccountName)}` : "",
          ].filter(Boolean);
          const suffix = acct.isPrimary ? " (primary)" : "";
          appendMetaRow(churchOriginalTarget, `Account ${idx + 1}`, `${labelParts.join(" | ")}${suffix}`);
        });
      } else {
        appendMetaRow(churchOriginalTarget, "Bank accounts", "-");
      }
      appendMetaRow(churchOriginalTarget, "CIPC document", `${cipcName}${cipcBytes}`);
      appendMetaRow(churchOriginalTarget, "Representative ID", `${representativeIdName}${representativeIdBytes}`);
      appendMetaRow(churchOriginalTarget, "Proof of address", `${proofOfAddressName}${proofOfAddressBytes}`);
      appendMetaRow(churchOriginalTarget, "Representative authority", representativeAuthorityLabel);
      appendMetaRow(
        churchOriginalTarget,
        "Authority confirmed",
        request.representativeAuthorityConfirmedAt ? formatDate(request.representativeAuthorityConfirmedAt) : "-"
      );
      if (request.representativeAuthorityType === "authorized_by_resolution" || hasRepresentativeAuthorization) {
        appendMetaRow(
          churchOriginalTarget,
          "Authorization letter",
          `${representativeAuthorizationName}${representativeAuthorizationBytes}`
        );
      }
      appendMetaRow(churchOriginalTarget, "Bank proof", `${bankName}${bankBytes}`);
      appendMetaRow(churchOriginalTarget, "Bank proof freshness", bankProofFreshness);
      if (churchHistory) churchFragment.appendChild(churchHistory.details);
      el.onboardingDetailsChurch.replaceChildren(churchFragment);
    }

    if (el.onboardingDetailsAdmin) {
      const adminFragment = document.createDocumentFragment();
      const appendMetaRow = (container, label, value) => {
        const row = document.createElement("p");
        row.className = "meta-line onboarding-detail-row";
        const labelNode = document.createElement("span");
        labelNode.className = "onboarding-detail-label";
        labelNode.textContent = label;
        const valueNode = document.createElement("span");
        valueNode.className = "onboarding-detail-value";
        valueNode.textContent = value || "-";
        row.append(labelNode, valueNode);
        container.appendChild(row);
      };
      const createHistorySection = () => {
        const details = document.createElement("details");
        details.className = "onboarding-history";
        const summary = document.createElement("summary");
        summary.textContent = "Historical onboarding snapshot";
        const body = document.createElement("div");
        body.className = "meta-stack meta-stack-sm";
        details.append(summary, body);
        return { details, body };
      };
      let adminHistory = null;
      let adminOriginalTarget = adminFragment;
      if (currentAdmins.length) {
        currentAdmins.forEach((admin, idx) => {
          appendMetaRow(
            adminFragment,
            idx === 0 ? "Current admin login" : `Current admin login ${idx + 1}`,
            [admin.fullName || "", admin.email || "", admin.phone || ""].filter(Boolean).join(" | ") || "-"
          );
        });
        adminHistory = createHistorySection();
        adminOriginalTarget = adminHistory.body;
      }
      appendMetaRow(adminOriginalTarget, "Full name", request.adminFullName || "-");
      appendMetaRow(adminOriginalTarget, "Phone", request.adminPhone || "-");
      appendMetaRow(adminOriginalTarget, "Email", request.adminEmail || "-");
      appendMetaRow(adminOriginalTarget, "Email verified", verifiedEmail);
      appendMetaRow(adminOriginalTarget, "Verified by", request.verifiedBy || "-");
      appendMetaRow(adminOriginalTarget, "Verified at", formatDate(request.verifiedAt));
      appendMetaRow(adminOriginalTarget, "Current review note", currentNote || "-");
      if (adminHistory) adminFragment.appendChild(adminHistory.details);
      el.onboardingDetailsAdmin.replaceChildren(adminFragment);
    }

    if (el.onboardingActionMeta) {
      if (!request.adminEmailVerified) {
        el.onboardingActionMeta.textContent =
          "Admin email is not verified yet. Approval is disabled until the church admin verifies their onboarding email.";
      } else if (!complianceDocumentsReady) {
        el.onboardingActionMeta.textContent =
          "Representative ID and proof of address are required before this onboarding request can be approved.";
      } else if (!representativeAuthorityReady) {
        el.onboardingActionMeta.textContent =
          request.representativeAuthorityType === "authorized_by_resolution"
            ? "Representative authorization letter or church resolution is required before approval."
            : "Representative authority confirmation is required before approval.";
      } else if (directSettlementRequested && !bankProofFreshnessReady) {
        el.onboardingActionMeta.textContent =
          "Direct settlement was requested. Approval is disabled until bank proof freshness is confirmed.";
      } else {
        el.onboardingActionMeta.textContent = "Email and KYC checks are ready. You can approve or reject this request.";
      }
    }

    if (el.onboardingReviewNoteInput) {
      el.onboardingReviewNoteInput.value = currentNote;
    }
    const isPending = String(request.verificationStatus || "").toLowerCase() === "pending";
    const isRejected = String(request.verificationStatus || "").toLowerCase() === "rejected";
    const isApproved = String(request.verificationStatus || "").toLowerCase() === "approved";
    if (el.onboardingAnchorTrialField) {
      el.onboardingAnchorTrialField.classList.toggle("hidden", !isSuperOwner() || !isPending);
    }
    if (el.onboardingAnchorTrialInput) {
      el.onboardingAnchorTrialInput.disabled = !isSuperOwner() || !isPending;
      el.onboardingAnchorTrialInput.checked = false;
    }
    const hasCipc = !!request.cipcFilename || Number(request.cipcBytes || 0) > 0;
    const hasBank = !!request.bankConfirmationFilename || Number(request.bankConfirmationBytes || 0) > 0;
    if (el.onboardingDownloadCipcBtn) el.onboardingDownloadCipcBtn.disabled = !hasCipc;
    if (el.onboardingDownloadRepresentativeIdBtn) el.onboardingDownloadRepresentativeIdBtn.disabled = !hasRepresentativeId;
    if (el.onboardingDownloadProofOfAddressBtn) el.onboardingDownloadProofOfAddressBtn.disabled = !hasProofOfAddress;
    if (el.onboardingDownloadRepresentativeAuthorizationBtn) {
      el.onboardingDownloadRepresentativeAuthorizationBtn.disabled = !hasRepresentativeAuthorization;
    }
    if (el.onboardingDownloadBankBtn) el.onboardingDownloadBankBtn.disabled = !hasBank;
    if (el.onboardingEditBtn) el.onboardingEditBtn.disabled = false;
    if (el.onboardingReplaceCipcBtn) el.onboardingReplaceCipcBtn.disabled = false;
    if (el.onboardingReplaceRepresentativeIdBtn) el.onboardingReplaceRepresentativeIdBtn.disabled = false;
    if (el.onboardingReplaceProofOfAddressBtn) el.onboardingReplaceProofOfAddressBtn.disabled = false;
    if (el.onboardingReplaceRepresentativeAuthorizationBtn) el.onboardingReplaceRepresentativeAuthorizationBtn.disabled = false;
    if (el.onboardingReplaceBankBtn) el.onboardingReplaceBankBtn.disabled = false;
    if (el.onboardingConfirmBankProofBtn) {
      el.onboardingConfirmBankProofBtn.disabled = !(isPending && hasBank && directSettlementRequested && !bankProofFreshnessReady);
      el.onboardingConfirmBankProofBtn.textContent = bankProofFreshnessReady ? "Bank proof confirmed" : "Confirm bank proof";
    }
    if (el.onboardingApproveBtn) {
      el.onboardingApproveBtn.disabled = !(
        isPending &&
        request.adminEmailVerified &&
        complianceDocumentsReady &&
        representativeAuthorityReady &&
        (!directSettlementRequested || bankProofFreshnessReady)
      );
    }
    if (el.onboardingRejectBtn) el.onboardingRejectBtn.disabled = !isPending;
    if (el.onboardingPauseChurchBtn) {
      const canPauseChurch =
        isApproved &&
        !!(request.approvedChurchId || currentChurch?.id) &&
        currentChurch?.active !== false;
      el.onboardingPauseChurchBtn.disabled = !canPauseChurch;
      el.onboardingPauseChurchBtn.textContent =
        isApproved && currentChurch?.active === false ? "Church paused" : "Pause church";
    }
    if (el.onboardingDeleteBtn) el.onboardingDeleteBtn.disabled = !isRejected;
    syncOnboardingDetailDialog();
  }

  async function loadOnboardingRequests() {
    renderSkeletonRows(el.onboardingBody, 7, 9);
    const query = currentOnboardingFilters();
    const isPendingFilter = String(query.status || "").toLowerCase() === "pending";
    state.onboardingFilters = query;

    const data = await apiRequest("/api/super/church-onboarding" + buildQuery(query));
    const rows = Array.isArray(data.requests) ? data.requests : [];
    const meta = data.meta || { count: 0, returned: rows.length, limit: query.limit, offset: query.offset };
    state.onboardingRows = rows;

    if (el.onboardingMeta) {
      el.onboardingMeta.textContent = `Showing ${meta.returned || rows.length} of ${meta.count || 0}`;
    }

    if (!rows.length) {
      renderEmpty(el.onboardingBody, 9, "No onboarding requests found.");
      state.selectedOnboardingId = "";
      renderOnboardingDetailPlaceholder("No onboarding requests found.");
      await refreshOnboardingPendingBadge({
        pendingCount: isPendingFilter ? Number(meta.count || 0) : undefined,
      });
      return;
    }

    renderRowsWithFragment(
      el.onboardingBody,
      rows.map((request) => {
        const tr = document.createElement("tr");
        const status = onboardingStatusText(request.verificationStatus);
        const statusClass = onboardingBadgeClass(request.verificationStatus);
        const rejected = String(request.verificationStatus || "").toLowerCase() === "rejected";
        const cipcReady = !!request.cipcFilename || Number(request.cipcBytes || 0) > 0;
        const representativeIdReady = !!request.representativeIdFilename || Number(request.representativeIdBytes || 0) > 0;
        const proofOfAddressReady = !!request.proofOfAddressFilename || Number(request.proofOfAddressBytes || 0) > 0;
        const representativeAuthorizationReady =
          !!request.representativeAuthorizationFilename || Number(request.representativeAuthorizationBytes || 0) > 0;
        const representativeAuthorityReady =
          !!request.representativeAuthorityType &&
          !!request.representativeAuthorityConfirmedAt &&
          (request.representativeAuthorityType !== "authorized_by_resolution" || representativeAuthorizationReady);
        const bankReady = !!request.bankConfirmationFilename || Number(request.bankConfirmationBytes || 0) > 0;
        const bankFreshnessReady = !!request.bankProofFreshnessConfirmedAt;
        const notePreview = String(request.verificationNote || "").trim();
        const shortNote = notePreview.length > 64 ? `${notePreview.slice(0, 64)}...` : notePreview || "-";

        tr.appendChild(createTableCell(request.churchName || "-"));
        tr.appendChild(createTableCell(request.requestedJoinCode || "-"));
        tr.appendChild(createTableCell(request.adminFullName || "-"));
        tr.appendChild(createTableCellWithBadge(request.adminEmailVerified ? "active" : "pending", request.adminEmailVerified ? "Verified" : "Pending"));

        const docsTd = document.createElement("td");
        docsTd.append(
          createBadge(cipcReady ? "active" : "pending", `CIPC ${cipcReady ? "Yes" : "No"}`),
          document.createTextNode(" "),
          createBadge(representativeIdReady ? "active" : "pending", `ID ${representativeIdReady ? "Yes" : "No"}`),
          document.createTextNode(" "),
          createBadge(proofOfAddressReady ? "active" : "pending", `Address ${proofOfAddressReady ? "Yes" : "No"}`),
          document.createTextNode(" "),
          createBadge(representativeAuthorityReady ? "active" : "pending", `Authority ${representativeAuthorityReady ? "Yes" : "No"}`),
          document.createTextNode(" "),
          createBadge(bankReady ? "active" : "pending", `Bank ${bankReady ? "Yes" : "No"}`),
          document.createTextNode(" "),
          createBadge(bankFreshnessReady ? "active" : "pending", `Recent ${bankFreshnessReady ? "Yes" : "No"}`)
        );
        tr.appendChild(docsTd);

        tr.appendChild(createTableCellWithBadge(statusClass, status));
        tr.appendChild(createTableCell(formatDate(request.createdAt)));

        const noteTd = document.createElement("td");
        noteTd.title = notePreview || "";
        noteTd.textContent = shortNote;
        tr.appendChild(noteTd);

        const actionsTd = document.createElement("td");
        actionsTd.className = "actions-cell";
        actionsTd.append(
          createActionButton("View", "view", request.id),
          createActionButton("CIPC", "cipc", request.id),
          createActionButton("ID", "representative-id", request.id),
          createActionButton("Address", "proof-of-address", request.id),
          createActionButton("Auth", "representative-authorization", request.id),
          createActionButton("Bank", "bank", request.id)
        );
        if (rejected) {
          actionsTd.append(createActionButton("Delete", "delete", request.id, "btn danger ghost"));
        }
        tr.appendChild(actionsTd);
        return tr;
      })
    );

    if (!state.selectedOnboardingId || !findOnboardingRequest(state.selectedOnboardingId)) {
      state.selectedOnboardingId = rows[0].id;
    }
    await loadOnboardingDetail(state.selectedOnboardingId);
    await refreshOnboardingPendingBadge({
      pendingCount: isPendingFilter ? Number(meta.count || rows.length) : undefined,
    });
  }

  async function loadOnboardingDetail(requestId) {
    if (!requestId) {
      state.selectedOnboardingId = "";
      state.selectedOnboardingDetail = null;
      renderOnboardingDetailPlaceholder("Select a request to view details.");
      return;
    }
    const data = await apiRequest(`/api/super/church-onboarding/${encodeURIComponent(requestId)}`);
    const request = data.request || null;
    state.selectedOnboardingId = request ? request.id : requestId;
    state.selectedOnboardingDetail = request;
    renderOnboardingDetail(request);
  }

  async function previewOnboardingDocument(requestId, documentType) {
    if (!requestId) {
      toast("Select an onboarding request first", "error");
      return;
    }

    const response = await apiRequest(
      `/api/super/church-onboarding/${encodeURIComponent(requestId)}/documents/${encodeURIComponent(documentType)}?inline=1`,
      { raw: true }
    );
    const blob = await response.blob();
    const documentLabels = {
      cipc: "CIPC document",
      bank: "Proof of bank account",
      "representative-id": "Primary representative ID",
      "proof-of-address": "Proof of address",
      "representative-authorization": "Representative authorization letter",
    };
    const fallbackNames = {
      cipc: "cipc-document",
      bank: "bank-confirmation",
      "representative-id": "representative-id-document",
      "proof-of-address": "proof-of-address-document",
      "representative-authorization": "representative-authorization-document",
    };
    const fallbackName = fallbackNames[documentType] || "onboarding-document";
    const filename = parseContentDispositionFilename(response.headers.get("content-disposition")) || `${fallbackName}.bin`;
    const mime = String(response.headers.get("content-type") || blob.type || "").toLowerCase();

    revokePreviewObjectUrl();
    state.previewObjectUrl = URL.createObjectURL(blob);

    if (el.documentPreviewTitle) {
      const label = documentLabels[documentType] || "Onboarding document";
      el.documentPreviewTitle.textContent = `Preview: ${label}`;
    }
    if (el.documentPreviewMeta) {
      el.documentPreviewMeta.textContent = `${filename} | ${mime || "unknown type"} | ${formatBytes(blob.size)}`;
    }
    if (el.documentPreviewOpenNewTab) {
      el.documentPreviewOpenNewTab.href = state.previewObjectUrl;
    }
    if (el.documentPreviewDownloadLink) {
      el.documentPreviewDownloadLink.href = state.previewObjectUrl;
      el.documentPreviewDownloadLink.download = filename;
    }

    if (el.documentPreviewContainer) {
      if (mime.includes("pdf")) {
        const iframe = document.createElement("iframe");
        iframe.title = "Document preview";
        iframe.src = state.previewObjectUrl;
        iframe.style.width = "100%";
        iframe.style.height = "70vh";
        iframe.style.border = "0";
        el.documentPreviewContainer.replaceChildren(iframe);
      } else if (mime.startsWith("image/")) {
        const wrapper = document.createElement("div");
        wrapper.style.padding = "12px";
        wrapper.style.textAlign = "center";
        const img = document.createElement("img");
        img.alt = "Document preview";
        img.src = state.previewObjectUrl;
        img.style.maxWidth = "100%";
        img.style.maxHeight = "70vh";
        img.style.objectFit = "contain";
        wrapper.appendChild(img);
        el.documentPreviewContainer.replaceChildren(wrapper);
      } else {
        const message = document.createElement("div");
        message.className = "meta-line";
        message.style.padding = "14px";
        message.textContent = "Inline preview is not available for this file type. Use Open in new tab or Download.";
        el.documentPreviewContainer.replaceChildren(message);
      }
    }

    if (el.documentPreviewDialog && typeof el.documentPreviewDialog.showModal === "function") {
      el.documentPreviewDialog.showModal();
    } else if (state.previewObjectUrl) {
      window.open(state.previewObjectUrl, "_blank", "noopener,noreferrer");
    }
  }

  function blankBankAccount(isPrimary = false) {
    return {
      bankName: "",
      accountName: "",
      accountNumber: "",
      branchCode: "",
      accountType: "",
      isPrimary: !!isPrimary,
    };
  }

  function openChurchBankDialog() {
    const churchId = String(state.selectedChurchId || "").trim();
    if (!churchId) {
      toast("Select a church first", "error");
      return;
    }

    const churchName = state.selectedChurchDetail?.church?.name || selectedChurchById(churchId)?.name || "Church";
    const existing = Array.isArray(state.selectedChurchDetail?.bankAccounts)
      ? state.selectedChurchDetail.bankAccounts
      : [];

    state.churchBankDialogChurchId = churchId;
    state.churchBankDialogChurchName = churchName;
    state.churchBankAccountsDraft = cloneBankAccounts(existing);
    if (!state.churchBankAccountsDraft.length) state.churchBankAccountsDraft = [blankBankAccount(true)];

    if (el.churchBankDialogTitle) el.churchBankDialogTitle.textContent = `Edit bank accounts: ${churchName}`;
    if (el.churchBankDialogMeta) {
      el.churchBankDialogMeta.textContent = "Bank accounts are used for payouts. Choose one primary account.";
    }

    renderBankAccountsEditor(el.churchBankAccountsList, state.churchBankAccountsDraft, {
      primaryGroup: "churchBankPrimary",
    });
    void loadPaystackBanksOnce().then(() => {
      renderBankAccountsEditor(el.churchBankAccountsList, state.churchBankAccountsDraft, {
        primaryGroup: "churchBankPrimary",
      });
    });

    if (el.churchBankDialog && typeof el.churchBankDialog.showModal === "function") {
      el.churchBankDialog.showModal();
    }
  }

  async function saveChurchBankAccountsFromDialog() {
    const churchId = String(state.churchBankDialogChurchId || "").trim();
    if (!churchId) throw new Error("Missing church");

    const body = {
      bankAccounts: ensurePrimaryAccount(state.churchBankAccountsDraft || []),
    };
    await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}/bank-accounts`, {
      method: "PUT",
      body,
    });
    toast("Bank accounts updated", "success");
    await loadChurchDetail(churchId);
  }

  async function connectSelectedChurchPaystack() {
    const churchId = String(state.selectedChurchId || "").trim();
    if (!churchId) {
      toast("Select a church first", "error");
      return;
    }
    if (!isSuperOwner()) {
      toast("Only Super Owner can connect Paystack settlement.", "error");
      return;
    }
    const bankAccounts = Array.isArray(state.selectedChurchDetail?.bankAccounts)
      ? state.selectedChurchDetail.bankAccounts
      : [];
    if (!bankAccounts.length) {
      toast("Add a primary bank account first.", "error");
      return;
    }
    const primary = bankAccounts.find((acct) => acct?.isPrimary) || bankAccounts[0];
    const primaryVerificationStatus = String(primary?.verificationStatus || "pending").toLowerCase();
    const last4 = String(primary?.accountNumber || "").slice(-4);
    const churchName = state.selectedChurchDetail?.church?.name || selectedChurchById(churchId)?.name || "this church";
    const bankCode = String(primary?.branchCode || "").trim();
    if (primaryVerificationStatus !== "verified" && !String(primary?.id || "").trim()) {
      toast("Save the primary bank account before verifying Paystack settlement.", "error");
      return;
    }
    if (!bankCode) {
      toast("Add the primary bank code before connecting Paystack.", "error");
      return;
    }
    const ok = await confirmAction({
      title: primaryVerificationStatus === "verified" ? "Connect Paystack" : "Verify and connect Paystack",
      body:
        primaryVerificationStatus === "verified"
          ? `Connect ${churchName} to Paystack using ${primary?.bankName || "the primary bank"} account ending ${last4 || "----"}?`
          : `Verify ${churchName}'s primary bank account ending ${last4 || "----"} with Paystack, then connect the settlement subaccount if the account holder matches?`,
      okLabel: primaryVerificationStatus === "verified" ? "Connect Paystack" : "Verify & Connect",
      okVariant: "primary",
    });
    if (!ok) return;

    const btn = el.connectChurchPaystackBtn;
    const originalText = btn?.textContent || "";
    let detailReloaded = false;
    if (btn) {
      btn.disabled = true;
      btn.textContent = primaryVerificationStatus === "verified" ? "Connecting..." : "Verifying...";
    }
    try {
      if (primaryVerificationStatus !== "verified") {
        await apiRequest(
          `/api/super/churches/${encodeURIComponent(churchId)}/bank-accounts/${encodeURIComponent(primary.id)}/verify`,
          {
            method: "POST",
            body: { bankCode },
          }
        );
        if (btn) btn.textContent = "Connecting...";
      }
      await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}/paystack/connect`, {
        method: "POST",
      });
      toast("Paystack connected from primary bank account", "success");
      await loadChurchDetail(churchId);
      detailReloaded = true;
    } catch (err) {
      toast(err?.message || "Could not connect Paystack", "error");
      await loadChurchDetail(churchId)
        .then(() => {
          detailReloaded = true;
        })
        .catch(() => null);
    } finally {
      if (btn) {
        btn.disabled = false;
        if (!detailReloaded) btn.textContent = originalText || "Connect Paystack";
      }
    }
  }

  async function pauseSelectedChurchSettlement() {
    const churchId = String(state.selectedChurchId || "").trim();
    if (!churchId) {
      toast("Select a church first", "error");
      return;
    }
    if (!isSuperOwner()) {
      toast("Only Super Owner can pause settlement.", "error");
      return;
    }
    const churchName = state.selectedChurchDetail?.church?.name || selectedChurchById(churchId)?.name || "this church";
    // the church is emailed this reason, what still works and how to switch giving back on (founder 2026-10-25)
    const reason = await promptAction({
      title: "Pause online giving",
      body: `${churchName}'s contact, pastor and admins get an email with this reason, what still works, and how to switch giving back on.`,
      label: "Why (the church reads this)",
      placeholder: "Example: Paystack could not pay your gifts into the church's bank account because the bank says the account is frozen.",
      value: "Paystack could not pay your gifts into the church's bank account.",
      okLabel: "Pause settlement",
      okVariant: "danger",
      multiline: true,
    });
    if (reason === null) return;
    const cleanReason = String(reason || "").trim();
    if (!cleanReason) {
      toast("Add a compliance reason before pausing settlement.", "error");
      return;
    }
    const btn = el.pauseChurchSettlementBtn;
    if (btn) btn.disabled = true;
    try {
      const out = await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}/paystack/disconnect`, {
        method: "POST",
        body: { reason: cleanReason },
      });
      toast(givingNoticeWords("Online giving paused", out?.notice), out?.notice?.failed?.length || out?.notice?.noRecipients ? "error" : "success");
      await loadChurchDetail(churchId);
    } catch (err) {
      toast(err?.message || "Could not pause settlement", "error");
      await loadChurchDetail(churchId).catch(() => null);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // what the church was told: "emailed 3 people", or that nobody could be emailed
  function givingNoticeWords(lead, notice) {
    if (!notice) return lead;
    if (notice.noRecipients) return `${lead}. No email address on the church, its pastor or its admins: tell them yourself.`;
    const n = notice.sent?.length || 0;
    const failed = notice.failed?.length || 0;
    return `${lead}. Emailed ${n} ${n === 1 ? "person" : "people"} at the church${failed ? `; ${failed} could not be emailed` : ""}.`;
  }
  async function emailSelectedChurchPauseNotice() {
    const churchId = String(state.selectedChurchId || "").trim();
    if (!churchId) return;
    const churchName = state.selectedChurchDetail?.church?.name || selectedChurchById(churchId)?.name || "this church";
    // the reason on record is often internal ("pending KYB…"): ask for the words the church reads
    const churchReason = await promptAction({
      title: "Email the church why",
      body: `${churchName}'s contact, pastor and admins get an email that online giving is paused, with this reason, what still works and how to switch it back on.`,
      label: "Why (the church reads this)",
      placeholder: "Example: Paystack could not pay your gifts into the church's bank account because the bank says the account is frozen.",
      value: "Paystack could not pay your gifts into the church's bank account.",
      okLabel: "Send the email",
      okVariant: "primary",
      multiline: true,
    });
    if (churchReason === null) return;
    if (!String(churchReason || "").trim()) { toast("Write why giving is paused first.", "error"); return; }
    const btn = el.pauseNoticeChurchBtn;
    if (btn) btn.disabled = true;
    try {
      const out = await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}/paystack/pause-notice`, { method: "POST", body: { churchReason: String(churchReason).trim() } });
      toast(givingNoticeWords("Email sent", out?.notice), out?.notice?.failed?.length || out?.notice?.noRecipients ? "error" : "success");
    } catch (err) {
      toast(err?.message || "Could not send the email", "error");
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  async function verifySelectedChurchBankAccount(bankAccountId) {
    const churchId = String(state.selectedChurchId || "").trim();
    const accountId = String(bankAccountId || "").trim();
    if (!churchId || !accountId) {
      toast("Select a saved bank account first", "error");
      return;
    }
    const account = (state.selectedChurchDetail?.bankAccounts || []).find((row) => String(row?.id || "") === accountId);
    const bankCode = String(account?.branchCode || "").trim();
    if (!bankCode) {
      toast("Add the bank code/branch code before verification.", "error");
      return;
    }
    try {
      const data = await apiRequest(
        `/api/super/churches/${encodeURIComponent(churchId)}/bank-accounts/${encodeURIComponent(accountId)}/verify`,
        {
          method: "POST",
          body: { bankCode },
        }
      );
      toast(data?.bankAccount?.verifiedAccountName ? `Verified: ${data.bankAccount.verifiedAccountName}` : "Bank account verified", "success");
      await loadChurchDetail(churchId);
    } catch (err) {
      toast(err?.message || "Bank verification failed", "error");
      await loadChurchDetail(churchId).catch(() => null);
    }
  }

  async function verifySelectedOnboardingBankAccount(bankAccountId) {
    const requestId = String(state.onboardingEditDraft?.requestId || state.selectedOnboardingId || "").trim();
    const accountId = String(bankAccountId || "").trim();
    if (!requestId || !accountId) {
      toast("Save the onboarding bank account before verification.", "error");
      return;
    }
    const account = (state.onboardingEditDraft?.bankAccounts || []).find((row) => String(row?.id || "") === accountId);
    const bankCode = String(account?.branchCode || "").trim();
    if (!bankCode) {
      toast("Select the bank before verification.", "error");
      return;
    }
    try {
      await saveOnboardingEditsFromDialog();
      const savedAccount = (state.selectedOnboardingDetail?.bankAccounts || []).find((row) => String(row?.id || "") === accountId);
      const savedBankCode = String(savedAccount?.branchCode || bankCode).trim();
      const data = await apiRequest(
        `/api/super/church-onboarding/${encodeURIComponent(requestId)}/bank-accounts/${encodeURIComponent(accountId)}/verify`,
        {
          method: "POST",
          body: { bankCode: savedBankCode },
        }
      );
      toast(data?.bankAccount?.verifiedAccountName ? `Verified: ${data.bankAccount.verifiedAccountName}` : "Onboarding bank account verified", "success");
      const fresh = await apiRequest(`/api/super/church-onboarding/${encodeURIComponent(requestId)}`);
      state.selectedOnboardingDetail = fresh.request || fresh.onboarding || fresh;
      state.onboardingEditDraft = {
        requestId,
        bankAccounts: cloneBankAccounts(Array.isArray(state.selectedOnboardingDetail?.bankAccounts) ? state.selectedOnboardingDetail.bankAccounts : []),
      };
      renderBankAccountsEditor(el.onboardingBankAccountsList, state.onboardingEditDraft.bankAccounts, {
        primaryGroup: "onboardingBankPrimary",
        verifySaved: true,
      });
      renderOnboardingDetail(state.selectedOnboardingDetail);
    } catch (err) {
      toast(err?.message || "Bank verification failed", "error");
    }
  }

  function openOnboardingEditDialog() {
    const request = state.selectedOnboardingDetail;
    if (!request?.id) {
      toast("Select an onboarding request first", "error");
      return;
    }

    state.onboardingEditDraft = {
      requestId: request.id,
      bankAccounts: cloneBankAccounts(Array.isArray(request.bankAccounts) ? request.bankAccounts : []),
    };
    if (!state.onboardingEditDraft.bankAccounts.length) state.onboardingEditDraft.bankAccounts = [blankBankAccount(true)];

    if (el.onboardingEditDialogTitle) el.onboardingEditDialogTitle.textContent = "Edit onboarding request";
    if (el.onboardingEditDialogMeta) {
      el.onboardingEditDialogMeta.textContent =
        "Updating the admin email will reset email verification and require a new code to be sent.";
    }

    if (el.onboardingEditChurchName) el.onboardingEditChurchName.value = request.churchName || "";
    if (el.onboardingEditJoinCode) el.onboardingEditJoinCode.value = String(request.requestedJoinCode || "").toUpperCase();
    if (el.onboardingEditChurchAddressLine1) el.onboardingEditChurchAddressLine1.value = request.churchAddressLine1 || "";
    if (el.onboardingEditChurchAddressLine2) el.onboardingEditChurchAddressLine2.value = request.churchAddressLine2 || "";
    if (el.onboardingEditChurchCity) el.onboardingEditChurchCity.value = request.churchCity || "";
    if (el.onboardingEditChurchProvince) el.onboardingEditChurchProvince.value = request.churchProvince || "";
    if (el.onboardingEditChurchPostalCode) el.onboardingEditChurchPostalCode.value = request.churchPostalCode || "";
    if (el.onboardingEditChurchCountry) el.onboardingEditChurchCountry.value = request.churchCountry || "South Africa";
    if (el.onboardingEditChurchContactName) el.onboardingEditChurchContactName.value = request.churchContactName || "";
    if (el.onboardingEditChurchContactPhone) el.onboardingEditChurchContactPhone.value = request.churchContactPhone || "";
    if (el.onboardingEditChurchContactEmail) el.onboardingEditChurchContactEmail.value = request.churchContactEmail || "";
    if (el.onboardingEditPastorFullName) el.onboardingEditPastorFullName.value = request.pastorFullName || "";
    if (el.onboardingEditPastorPhone) el.onboardingEditPastorPhone.value = request.pastorPhone || "";
    if (el.onboardingEditPastorEmail) el.onboardingEditPastorEmail.value = request.pastorEmail || "";
    if (el.onboardingEditAdminName) el.onboardingEditAdminName.value = request.adminFullName || "";
    if (el.onboardingEditAdminPhone) el.onboardingEditAdminPhone.value = request.adminPhone || "";
    if (el.onboardingEditAdminEmail) el.onboardingEditAdminEmail.value = request.adminEmail || "";
    if (el.onboardingEditRepresentativeAuthorityType) {
      el.onboardingEditRepresentativeAuthorityType.value =
        request.representativeAuthorityType === "authorized_by_resolution"
          ? "authorized_by_resolution"
          : "listed_on_registration";
    }
    if (el.onboardingEditRepresentativeAuthorityConfirmed) {
      el.onboardingEditRepresentativeAuthorityConfirmed.checked = !!request.representativeAuthorityConfirmedAt;
    }

    renderBankAccountsEditor(el.onboardingBankAccountsList, state.onboardingEditDraft.bankAccounts, {
      primaryGroup: "onboardingBankPrimary",
      verifySaved: true,
    });
    void loadPaystackBanksOnce().then(() => {
      renderBankAccountsEditor(el.onboardingBankAccountsList, state.onboardingEditDraft.bankAccounts, {
        primaryGroup: "onboardingBankPrimary",
        verifySaved: true,
      });
    });

    if (el.onboardingEditDialog && typeof el.onboardingEditDialog.showModal === "function") {
      el.onboardingEditDialog.showModal();
    }
  }

  async function saveOnboardingEditsFromDialog() {
    const draft = state.onboardingEditDraft;
    const requestId = String(draft?.requestId || "").trim();
    if (!requestId) throw new Error("Missing onboarding request");

    const churchName = String(el.onboardingEditChurchName?.value || "").trim();
    const requestedJoinCode = String(el.onboardingEditJoinCode?.value || "").trim().toUpperCase();
    const churchAddressLine1 = String(el.onboardingEditChurchAddressLine1?.value || "").trim();
    const churchAddressLine2 = String(el.onboardingEditChurchAddressLine2?.value || "").trim();
    const churchCity = String(el.onboardingEditChurchCity?.value || "").trim();
    const churchProvince = String(el.onboardingEditChurchProvince?.value || "").trim();
    const churchPostalCode = String(el.onboardingEditChurchPostalCode?.value || "").trim();
    const churchCountry = String(el.onboardingEditChurchCountry?.value || "").trim() || "South Africa";
    const churchContactName = String(el.onboardingEditChurchContactName?.value || "").trim();
    const churchContactPhone = String(el.onboardingEditChurchContactPhone?.value || "").trim();
    const churchContactEmail = String(el.onboardingEditChurchContactEmail?.value || "").trim();
    const pastorFullName = String(el.onboardingEditPastorFullName?.value || "").trim();
    const pastorPhone = String(el.onboardingEditPastorPhone?.value || "").trim();
    const pastorEmail = String(el.onboardingEditPastorEmail?.value || "").trim();
    const adminFullName = String(el.onboardingEditAdminName?.value || "").trim();
    const adminPhone = String(el.onboardingEditAdminPhone?.value || "").trim();
    const adminEmail = String(el.onboardingEditAdminEmail?.value || "").trim();
    const representativeAuthorityType =
      String(el.onboardingEditRepresentativeAuthorityType?.value || "").trim() === "authorized_by_resolution"
        ? "authorized_by_resolution"
        : "listed_on_registration";
    const representativeAuthorityConfirmed = !!el.onboardingEditRepresentativeAuthorityConfirmed?.checked;

    const body = {
      churchName,
      requestedJoinCode,
      churchAddressLine1,
      churchAddressLine2,
      churchCity,
      churchProvince,
      churchPostalCode,
      churchCountry,
      churchContactName,
      churchContactPhone,
      churchContactEmail,
      pastorFullName,
      pastorPhone,
      pastorEmail,
      adminFullName,
      adminPhone,
      adminEmail,
      representativeAuthorityType,
      representativeAuthorityConfirmed,
      bankAccounts: ensurePrimaryAccount(draft?.bankAccounts || []),
    };

    await apiRequest(`/api/super/church-onboarding/${encodeURIComponent(requestId)}`, {
      method: "PATCH",
      body,
    });
    toast("Onboarding request updated", "success");
    await loadOnboardingRequests();
    await loadOnboardingDetail(requestId);
  }

  async function replaceOnboardingDocumentFromPicker(documentType) {
    const requestId = String(state.selectedOnboardingId || "").trim();
    if (!requestId) {
      toast("Select an onboarding request first", "error");
      return;
    }
    const normalizedType = String(documentType || "").toLowerCase();
    const labels = {
      cipc: "CIPC document",
      bank: "Proof of bank account",
      "representative-id": "Primary representative ID",
      "proof-of-address": "Proof of address",
      "representative-authorization": "Representative authorization letter",
    };
    if (!labels[normalizedType]) return;

    const input = document.createElement("input");
    input.type = "file";
    input.accept = ".pdf,image/jpeg,image/png,image/webp";
    input.onchange = () => {
      const file = input.files && input.files[0];
      if (!file) return;

      void (async () => {
        try {
          const label = labels[normalizedType];
          const payload = await fileToPayload(file, { label, maxBytes: 10 * 1024 * 1024 });
          await apiRequest(
            `/api/super/church-onboarding/${encodeURIComponent(requestId)}/documents/${encodeURIComponent(normalizedType)}`,
            { method: "PUT", body: payload }
          );
          toast(`${label} updated`, "success");
          await loadOnboardingRequests();
          await loadOnboardingDetail(requestId);
        } catch (err) {
          toast(err?.message || "Upload failed", "error");
        }
      })();
    };
    input.click();
  }

  async function confirmOnboardingBankProofFreshness(requestId) {
    if (!requestId) {
      toast("Select an onboarding request first", "error");
      return;
    }
    const confirmed = await confirmAction({
      title: "Confirm bank proof",
      body: "Confirm you reviewed the bank proof and it is in the church name and not older than 3 months.",
      okLabel: "Confirm proof",
      okVariant: "primary",
    });
    if (!confirmed) return;

    let shouldRefresh = false;
    try {
      setBusy(el.onboardingConfirmBankProofBtn, true, "Confirming...", "Confirm bank proof");
      await apiRequest(`/api/super/church-onboarding/${encodeURIComponent(requestId)}`, {
        method: "PATCH",
        body: { bankProofFreshnessConfirmed: true },
      });
      toast("Bank proof confirmed", "success");
      shouldRefresh = true;
    } catch (err) {
      toast(err?.message || "Could not confirm bank proof", "error");
    } finally {
      setBusy(el.onboardingConfirmBankProofBtn, false, "Confirming...", "Confirm bank proof");
      if (shouldRefresh) {
        await loadOnboardingRequests();
        await loadOnboardingDetail(requestId);
      }
    }
  }

  async function approveOnboardingRequest(requestId) {
    if (!requestId) {
      toast("Select an onboarding request first", "error");
      return;
    }

    const note = String(el.onboardingReviewNoteInput?.value || "").trim();
    const grantAnchorChurchTrial = isSuperOwner() && el.onboardingAnchorTrialInput?.checked === true;
    const request = state.selectedOnboardingDetail || null;
    const churchName = request?.churchName || request?.currentChurch?.name || "this church";
    const confirmed = await confirmAction({
      title: grantAnchorChurchTrial ? "Approve Anchor church" : "Approve church",
      body: grantAnchorChurchTrial
        ? `Approve ${churchName} and grant full access free for six calendar months? The subscription trial starts immediately.`
        : `Approve ${churchName} and start the standard 30-day trial?`,
      okLabel: grantAnchorChurchTrial ? "Approve + grant 6 months" : "Approve church",
      okVariant: "primary",
    });
    if (!confirmed) return;
    let data;
    try {
      data = await apiRequest(`/api/super/church-onboarding/${encodeURIComponent(requestId)}/approve`, {
        method: "POST",
        body: { verificationNote: note, grantAnchorChurchTrial },
      });
    } catch (err) {
      if (err?.payload?.code === "ONBOARDING_ADMIN_EMAIL_NOT_VERIFIED") {
        toast("Ask the church admin to verify their onboarding email before approval.", "error");
        await loadOnboardingDetail(requestId);
        return;
      }
      if (err?.payload?.code === "ONBOARDING_BANK_PROOF_FRESHNESS_REQUIRED") {
        toast("Confirm the bank proof is in the church name and not older than 3 months before approval.", "error");
        await loadOnboardingDetail(requestId);
        return;
      }
      if (err?.payload?.code === "ONBOARDING_COMPLIANCE_DOCUMENTS_REQUIRED") {
        toast("Upload the representative ID and proof of address before approval.", "error");
        await loadOnboardingDetail(requestId);
        return;
      }
      if (
        err?.payload?.code === "ONBOARDING_COMPLIANCE_DOCUMENTS_UPGRADE_REQUIRED" ||
        err?.payload?.code === "ONBOARDING_REPRESENTATIVE_AUTHORITY_UPGRADE_REQUIRED"
      ) {
        toast("Onboarding compliance migrations are not fully applied yet. Run migrations and retry.", "error");
        await loadOnboardingDetail(requestId);
        return;
      }
      if (err?.payload?.code === "ONBOARDING_REPRESENTATIVE_AUTHORITY_REQUIRED") {
        toast("Confirm the representative is listed on official documents or authorized by church resolution before approval.", "error");
        await loadOnboardingDetail(requestId);
        return;
      }
      if (err?.payload?.code === "ONBOARDING_REPRESENTATIVE_AUTHORIZATION_REQUIRED") {
        toast("Upload the representative authorization letter or church resolution before approval.", "error");
        await loadOnboardingDetail(requestId);
        return;
      }
      throw err;
    }

    const tempPassword = data?.admin?.temporaryPassword || "";
    const trialEndsAt = data?.subscriptionTrial?.trialEndsAt || data?.subscriptionTrial?.currentPeriodEnd || null;
    const trialSummary = grantAnchorChurchTrial
      ? `Anchor church access is free for six months${trialEndsAt ? `, until ${formatDateOnly(trialEndsAt)}` : ""}.`
      : "The standard 30-day trial is active.";
    if (tempPassword) {
      await showMessageAction({
        title: "Onboarding approved",
        body: `${trialSummary} Save this temporary admin password securely now.`,
        detail: tempPassword,
        copyValue: tempPassword,
        okLabel: "Done",
      });
    } else {
      toast(grantAnchorChurchTrial ? "Anchor church approved · six months free" : "Onboarding approved", "success");
    }

    await loadOnboardingRequests();
    await loadOnboardingDetail(requestId);
  }

  async function rejectOnboardingRequest(requestId) {
    if (!requestId) {
      toast("Select an onboarding request first", "error");
      return;
    }

    const trimmedReason = String(el.onboardingReviewNoteInput?.value || "").trim();
    if (!trimmedReason) {
      toast("Review comment is required when rejecting", "error");
      el.onboardingReviewNoteInput?.focus();
      return;
    }

    await apiRequest(`/api/super/church-onboarding/${encodeURIComponent(requestId)}/reject`, {
      method: "POST",
      body: { verificationNote: trimmedReason },
    });

    toast("Onboarding request rejected", "success");
    await loadOnboardingRequests();
    await loadOnboardingDetail(requestId);
  }

  async function pauseApprovedOnboardingChurch(requestId) {
    if (!requestId) {
      toast("Select an onboarding request first", "error");
      return;
    }
    const request = state.selectedOnboardingDetail || null;
    const churchId = String(request?.approvedChurchId || request?.currentChurch?.id || "").trim();
    if (!churchId) {
      toast("This onboarding request is not linked to an approved church yet.", "error");
      return;
    }
    if (request?.currentChurch?.active === false) {
      toast("Church is already paused.", "info");
      return;
    }

    const churchName = request?.currentChurch?.name || request?.churchName || "this church";
    const paystackConnected = !!request?.currentPaystackStatus?.connected;
    const confirmed = await confirmAction({
      title: "Pause approved church",
      body: `Pause ${churchName}? The church remains approved for audit, but the live church is disabled while documents, bank proof, or Paystack setup are fixed.${
        paystackConnected ? "\n\nPaystack settlement is connected and will also be paused." : ""
      }`,
      okLabel: "Pause church",
      okVariant: "danger",
    });
    if (!confirmed) return;

    let shouldRefresh = false;
    try {
      setBusy(el.onboardingPauseChurchBtn, true, "Pausing...", "Pause church");
      await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}`, {
        method: "PATCH",
        body: { active: false },
      });
      if (paystackConnected) {
        await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}/paystack/disconnect`, {
          method: "POST",
          body: {
            reason: "Paused from onboarding review until documents, bank proof, or Paystack setup are fixed.",
          },
        });
      }
      toast(paystackConnected ? "Church and Paystack settlement paused." : "Church paused.", "success");
      shouldRefresh = true;
    } catch (err) {
      toast(err?.message || "Could not pause church", "error");
      shouldRefresh = true;
    } finally {
      setBusy(el.onboardingPauseChurchBtn, false, "Pausing...", "Pause church");
      if (shouldRefresh) {
        await loadOnboardingRequests();
        await loadOnboardingDetail(requestId);
      }
    }
  }

  function formatDateTimeLocalInput(value) {
    if (!value) return "";
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return "";
    const pad = (n) => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }

  function jobsStatusBadgeClass(status) {
    const s = String(status || "").toUpperCase();
    if (s === "PUBLISHED") return "active";
    if (s === "DRAFT") return "pending";
    return "inactive";
  }

  function jobsStatusLabel(status) {
    const s = String(status || "").toUpperCase();
    if (s === "DRAFT") return "Pending review";
    if (s === "PUBLISHED") return "Published";
    if (s === "CLOSED") return "Closed";
    return s || "-";
  }

  function createJobsMetaLine(text) {
    const line = document.createElement("p");
    line.className = "meta-line";
    line.textContent = text || "";
    return line;
  }

  function jobPublicUrl(job) {
    const slug = String(job?.slug || "").trim();
    if (!slug) return "";
    return `${window.location.origin.replace(/\/+$/, "")}/jobs/${encodeURIComponent(slug)}`;
  }

  function selectedJobById(jobId) {
    return state.companyJobsRows.find((job) => job.id === jobId) || null;
  }

  function selectedAnyJobById(jobId) {
    return (
      state.companyJobsRows.find((job) => job.id === jobId) ||
      state.jobsRows.find((job) => job.id === jobId) ||
      null
    );
  }

  function setJobFormMeta(message, kind = "info") {
    if (!el.jobFormMeta) return;
    el.jobFormMeta.className = `meta-line${kind === "error" ? " error" : ""}`;
    el.jobFormMeta.textContent = message || "Provide either application URL or application email.";
  }

  function resetJobForm() {
    state.selectedJobId = "";
    if (el.jobIdInput) el.jobIdInput.value = "";
    if (el.jobFormHeading) el.jobFormHeading.textContent = "Create ChurPay job";
    if (el.saveJobBtn) el.saveJobBtn.textContent = "Save advert";
    if (el.deleteJobBtn) el.deleteJobBtn.disabled = true;

    if (el.jobTitleInput) el.jobTitleInput.value = "";
    if (el.jobStatusSelect) el.jobStatusSelect.value = "DRAFT";
    if (el.jobEmploymentTypeSelect) el.jobEmploymentTypeSelect.value = "FULL_TIME";
    if (el.jobLocationInput) el.jobLocationInput.value = "South Africa";
    if (el.jobDepartmentInput) el.jobDepartmentInput.value = "";
    if (el.jobSummaryInput) el.jobSummaryInput.value = "";
    if (el.jobDescriptionInput) el.jobDescriptionInput.value = "";
    if (el.jobRequirementsInput) el.jobRequirementsInput.value = "";
    if (el.jobApplicationUrlInput) el.jobApplicationUrlInput.value = "";
    if (el.jobApplicationEmailInput) el.jobApplicationEmailInput.value = "";
    if (el.jobExpiresAtInput) el.jobExpiresAtInput.value = "";
    setJobFormMeta("");
  }

  function fillJobForm(job) {
    if (!job) return;
    if (job.churchId) {
      void previewJob(job.id);
      toast("Church jobs are reviewed here. Edit them from the church admin side.", "info");
      return;
    }
    state.selectedJobId = job.id;
    if (el.jobIdInput) el.jobIdInput.value = job.id;
    if (el.jobFormHeading) el.jobFormHeading.textContent = "Edit ChurPay job";
    if (el.saveJobBtn) el.saveJobBtn.textContent = "Save changes";
    if (el.deleteJobBtn) el.deleteJobBtn.disabled = false;

    if (el.jobTitleInput) el.jobTitleInput.value = job.title || "";
    if (el.jobStatusSelect) el.jobStatusSelect.value = String(job.status || "DRAFT").toUpperCase();
    if (el.jobEmploymentTypeSelect) el.jobEmploymentTypeSelect.value = String(job.employmentType || "FULL_TIME").toUpperCase();
    if (el.jobLocationInput) el.jobLocationInput.value = job.location || "South Africa";
    if (el.jobDepartmentInput) el.jobDepartmentInput.value = job.department || "";
    if (el.jobSummaryInput) el.jobSummaryInput.value = job.summary || "";
    if (el.jobDescriptionInput) el.jobDescriptionInput.value = job.description || "";
    if (el.jobRequirementsInput) el.jobRequirementsInput.value = job.requirements || "";
    if (el.jobApplicationUrlInput) el.jobApplicationUrlInput.value = job.applicationUrl || "";
    if (el.jobApplicationEmailInput) el.jobApplicationEmailInput.value = job.applicationEmail || "";
    if (el.jobExpiresAtInput) el.jobExpiresAtInput.value = formatDateTimeLocalInput(job.expiresAt);
    setJobFormMeta(`Editing ${job.title || "job advert"}`);
  }

  function currentJobsFilters() {
    return {
      scope: "church",
      status: String(el.jobsStatusSelect?.value || "").toUpperCase(),
      churchId: el.jobsChurchSelect?.value || "",
      search: el.jobsSearchInput?.value || "",
      limit: Math.max(1, Math.min(200, Number(el.jobsLimitInput?.value || 50))),
      offset: 0,
    };
  }

  function currentCompanyJobsFilters() {
    return {
      scope: "churpay",
      limit: 50,
      offset: 0,
    };
  }

  function renderJobRows(tbody, rows, mode = "church") {
    const colSpan = mode === "company" ? 7 : 8;
    if (!tbody) return;
    if (!rows.length) {
      renderEmpty(tbody, colSpan, mode === "company" ? "No ChurPay job adverts yet." : "No church job adverts found.");
      return;
    }

    renderRowsWithFragment(
      tbody,
      rows.map((job) => {
        const tr = document.createElement("tr");
        const status = String(job.status || "DRAFT").toUpperCase();
        const nextAction =
          status === "DRAFT"
            ? { status: "PUBLISHED", label: "Publish" }
            : status === "PUBLISHED"
              ? { status: "CLOSED", label: "Close" }
            : { status: "DRAFT", label: "Reopen review" };

        const titleTd = document.createElement("td");
        const strong = document.createElement("strong");
        strong.textContent = job.title || "-";
        titleTd.appendChild(strong);
        if (status === "DRAFT" && mode === "church") {
          titleTd.appendChild(createJobsMetaLine("Pending Super review before publishing"));
        }
        tr.appendChild(titleTd);
        if (mode === "church") {
          tr.appendChild(createTableCell(job.churchName || "-"));
        }
        tr.appendChild(createTableCell(String(job.employmentType || "").replaceAll("_", " ") || "-"));
        tr.appendChild(createTableCellWithBadge(jobsStatusBadgeClass(status), jobsStatusLabel(status)));
        tr.appendChild(createTableCell(formatDate(job.publishedAt)));
        tr.appendChild(createTableCell(formatDate(job.expiresAt)));

        const applyTd = document.createElement("td");
        if (job.applicationUrl) {
          const anchor = document.createElement("a");
          anchor.href = String(job.applicationUrl);
          anchor.target = "_blank";
          anchor.rel = "noopener noreferrer";
          anchor.textContent = "Link";
          applyTd.appendChild(anchor);
        } else {
          applyTd.textContent = job.applicationEmail || "-";
        }
        tr.appendChild(applyTd);

        const actionsTd = document.createElement("td");
        actionsTd.className = "actions-cell";
        actionsTd.appendChild(createDatasetButton("Preview", { jobAction: "preview", id: job.id }));
        if (mode === "company") {
          actionsTd.appendChild(createDatasetButton("Edit", { jobAction: "edit", id: job.id }));
        }
        actionsTd.appendChild(createDatasetButton(nextAction.label, { jobAction: "status", id: job.id, nextStatus: nextAction.status }));
        if (status === "PUBLISHED" && job.slug) {
          actionsTd.appendChild(createDatasetButton("Copy link", { jobAction: "copyLink", id: job.id }));
        }
        if (mode === "company") {
          actionsTd.appendChild(createDatasetButton("Delete", { jobAction: "delete", id: job.id }, "btn danger ghost"));
        }
        tr.appendChild(actionsTd);
        return tr;
      })
    );
  }

  async function loadJobs() {
    const query = currentJobsFilters();
    state.jobsFilters = query;

    renderSkeletonRows(el.jobsBody, 8, 6);
    const data = await apiRequest("/api/super/jobs" + buildQuery(query));
    const rows = Array.isArray(data.jobs) ? data.jobs : [];
    const meta = data.meta || { count: 0, returned: rows.length };
    state.jobsRows = rows;

    if (el.jobsMeta) {
      el.jobsMeta.textContent = `Showing ${meta.returned || rows.length} of ${meta.count || 0} church-submitted adverts`;
    }

    renderJobRows(el.jobsBody, rows, "church");
  }

  async function loadCompanyJobs() {
    renderSkeletonRows(el.companyJobsBody, 7, 5);
    const data = await apiRequest("/api/super/jobs" + buildQuery(currentCompanyJobsFilters()));
    const rows = Array.isArray(data.jobs) ? data.jobs : [];
    const meta = data.meta || { count: 0, returned: rows.length };
    state.companyJobsRows = rows;

    if (el.companyJobsMeta) {
      el.companyJobsMeta.textContent = `Showing ${meta.returned || rows.length} of ${meta.count || 0} ChurPay adverts`;
    }

    renderJobRows(el.companyJobsBody, rows, "company");

    if (state.selectedJobId) {
      const selected = selectedJobById(state.selectedJobId);
      if (selected) fillJobForm(selected);
      else resetJobForm();
    }
  }

  async function previewJob(jobId) {
    const job = selectedAnyJobById(jobId);
    if (!job) {
      toast("Job advert not found", "error");
      return;
    }
    const url = jobPublicUrl(job);
    const detail = [
      job.churchName ? `Church: ${job.churchName}` : "Owner: ChurPay",
      `Status: ${jobsStatusLabel(job.status)}`,
      `Type: ${String(job.employmentType || "").replaceAll("_", " ") || "-"}`,
      `Location: ${job.location || "-"}`,
      job.department ? `Department: ${job.department}` : "",
      job.summary ? `Summary: ${job.summary}` : "",
      "",
      job.description ? `Description:\n${job.description}` : "",
      job.requirements ? `Requirements:\n${job.requirements}` : "",
      "",
      job.applicationUrl ? `Apply URL: ${job.applicationUrl}` : "",
      job.applicationEmail ? `Apply email: ${job.applicationEmail}` : "",
      url ? `Public link: ${url}` : "",
    ]
      .filter((line) => line !== "")
      .join("\n");

    await showMessageAction({
      title: job.title || "Job advert",
      body: job.churchId ? "Church-submitted advert preview." : "ChurPay company advert preview.",
      detail,
      okLabel: "Done",
      copyValue: url || "",
    });
  }

  async function saveJobFromForm() {
    const jobId = String(el.jobIdInput?.value || "").trim();
    const payload = {
      title: String(el.jobTitleInput?.value || "").trim(),
      status: String(el.jobStatusSelect?.value || "DRAFT").trim().toUpperCase(),
      employmentType: String(el.jobEmploymentTypeSelect?.value || "FULL_TIME").trim().toUpperCase(),
      location: String(el.jobLocationInput?.value || "").trim(),
      department: String(el.jobDepartmentInput?.value || "").trim(),
      summary: String(el.jobSummaryInput?.value || "").trim(),
      description: String(el.jobDescriptionInput?.value || "").trim(),
      requirements: String(el.jobRequirementsInput?.value || "").trim(),
      applicationUrl: String(el.jobApplicationUrlInput?.value || "").trim(),
      applicationEmail: String(el.jobApplicationEmailInput?.value || "").trim(),
      expiresAt: String(el.jobExpiresAtInput?.value || "").trim(),
    };

    if (!payload.title) {
      setJobFormMeta("Title is required.", "error");
      el.jobTitleInput?.focus();
      return;
    }
    if (!payload.description) {
      setJobFormMeta("Description is required.", "error");
      el.jobDescriptionInput?.focus();
      return;
    }
    if (!payload.applicationUrl && !payload.applicationEmail) {
      setJobFormMeta("Provide application URL or application email.", "error");
      el.jobApplicationUrlInput?.focus();
      return;
    }

    const body = {
      title: payload.title,
      churchId: null,
      status: payload.status,
      employmentType: payload.employmentType,
      location: payload.location || "South Africa",
      department: payload.department || null,
      summary: payload.summary || null,
      description: payload.description,
      requirements: payload.requirements || null,
      applicationUrl: payload.applicationUrl || null,
      applicationEmail: payload.applicationEmail || null,
      expiresAt: payload.expiresAt || null,
    };

    const isEdit = !!jobId;
    const path = isEdit ? `/api/super/jobs/${encodeURIComponent(jobId)}` : "/api/super/jobs";
    const method = isEdit ? "PATCH" : "POST";
    const data = await apiRequest(path, { method, body });
    const saved = data?.job || null;

    toast(isEdit ? "Job advert updated" : "Job advert created", "success");
    await loadCompanyJobs();
    if (saved) fillJobForm(saved);
    else resetJobForm();
  }

  async function updateJobStatus(jobId, status) {
    const targetStatus = String(status || "").toUpperCase();
    if (!jobId || !targetStatus) return;
    await apiRequest(`/api/super/jobs/${encodeURIComponent(jobId)}`, {
      method: "PATCH",
      body: { status: targetStatus },
    });
    toast(`Job moved to ${jobsStatusLabel(targetStatus).toLowerCase()}`, "success");
    await loadJobs();
    await loadCompanyJobs();
    const refreshed = selectedJobById(jobId);
    if (refreshed && state.selectedJobId === jobId) fillJobForm(refreshed);
  }

  async function deleteJobAdvert(jobId) {
    if (!jobId) return;
    const job = selectedJobById(jobId);
    const label = job?.title || jobId;
    const confirmed = await confirmAction({
      title: "Delete job advert",
      body: `Delete job advert "${label}"? This cannot be undone.`,
      okLabel: "Delete advert",
      okVariant: "danger",
    });
    if (!confirmed) return;

    await apiRequest(`/api/super/jobs/${encodeURIComponent(jobId)}`, { method: "DELETE" });
    toast("Job advert deleted", "success");
    if (state.selectedJobId === jobId) resetJobForm();
    await loadCompanyJobs();
  }

  function currentTxFilters() {
    const rawStatus = String(el.txStatusSelect?.value || "PAID").trim().toUpperCase();
    return {
      churchId: el.txChurchSelect?.value || "",
      fundId: el.txFundSelect?.value || "",
      provider: el.txProviderSelect?.value || "",
      status: rawStatus,
      search: el.txSearchInput?.value || "",
      from: el.txFromInput?.value || "",
      to: el.txToInput?.value || "",
      limit: Math.max(1, Math.min(200, Number(el.txLimitInput?.value || 25))),
      offset: 0,
    };
  }

  async function loadTransactions() {
    const query = currentTxFilters();
    state.txFilters = query;

    renderSkeletonRows(el.transactionsBody, 8, 11);
    const data = await apiRequest("/api/super/transactions" + buildQuery(query));
    const rows = Array.isArray(data.transactions) ? data.transactions : [];
    const meta = data.meta || { count: 0, returned: rows.length, limit: query.limit, offset: query.offset };

    el.txMeta.textContent = `Showing ${meta.returned || rows.length} of ${meta.count || 0}`;

    if (!rows.length) {
      renderEmpty(el.transactionsBody, 11, "No transactions found.");
      return;
    }

    renderRowsWithFragment(
      el.transactionsBody,
      rows.map((tx) => {
        const tr = document.createElement("tr");
        const status = String(tx.status || "PAID").toUpperCase();
        tr.appendChild(createTableCell(tx.reference || "-"));
        tr.appendChild(createTableCell(formatMoney(tx.amount)));
        tr.appendChild(createTableCell(formatMoney(tx.platformFeeAmount)));
        tr.appendChild(createTableCell(formatMoney(tx.amountGross || tx.amount)));
        tr.appendChild(createTableCell(formatMoney(tx.superadminCutAmount)));
        tr.appendChild(createTableCell(tx.churchName || "-"));
        tr.appendChild(createTableCell(transactionFundLabel(tx)));
        tr.appendChild(createTableCell(formatPayerDisplay(tx)));
        tr.appendChild(createTableCell((tx.provider || tx.channel || "-").toUpperCase()));
        tr.appendChild(createTableCellWithBadge(statusBadgeClass(status), status));
        tr.appendChild(createTableCell(formatDate(tx.createdAt)));
        return tr;
      })
    );
  }

  async function exportTransactions() {
    const query = Object.assign({}, state.txFilters, { limit: 10000, offset: 0 });
    const response = await apiRequest("/api/super/transactions/export" + buildQuery(query), { raw: true });
    const blob = await response.blob();
    const filename = parseContentDispositionFilename(response.headers.get("content-disposition"));
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = filename || "super-transactions.csv";
    document.body.appendChild(anchor);
    anchor.click();
    anchor.remove();
    URL.revokeObjectURL(url);
    toast("CSV export downloaded", "success");
  }

  async function loadFunds() {
    renderSkeletonRows(el.fundsBody, 6, 6);
    const query = {
      churchId: el.fundChurchSelect?.value || "",
      search: el.fundSearchInput?.value || "",
      limit: 200,
      offset: 0,
    };

    const data = await apiRequest("/api/super/funds" + buildQuery(query));
    const rows = Array.isArray(data.funds) ? data.funds : [];
    state.funds = rows;

    if (!rows.length) {
      renderEmpty(el.fundsBody, 6, "No funds found.");
      return;
    }

    renderRowsWithFragment(
      el.fundsBody,
      rows.map((fund) => {
        const tr = document.createElement("tr");
        tr.appendChild(createTableCell(fund.name || "-"));
        tr.appendChild(createTableCell(fund.code || "-"));
        tr.appendChild(createTableCell(fund.churchName || "-"));
        tr.appendChild(createTableCellWithBadge(fund.active ? "active" : "inactive", fund.active ? "Active" : "Inactive"));
        tr.appendChild(createTableCell(formatDate(fund.createdAt)));
        const actionsTd = document.createElement("td");
        actionsTd.className = "actions-cell";
        actionsTd.appendChild(createDatasetButton("View QR", { fundAction: "qr", id: fund.id }));
        actionsTd.appendChild(createDatasetButton("Edit", { fundAction: "edit", id: fund.id }));
        actionsTd.appendChild(createDatasetButton(fund.active ? "Disable" : "Enable", { fundAction: "toggle", id: fund.id, active: fund.active ? "1" : "0" }));
        tr.appendChild(actionsTd);
        return tr;
      })
    );
  }

  async function loadProjects() {
    renderSkeletonRows(el.projectsBody, 7, 5);
    const query = {
      status: el.projectStatusSelect?.value || "",
      churchId: el.projectChurchSelect?.value || "",
      search: el.projectSearchInput?.value || "",
      limit: 200,
      offset: 0,
    };
    const data = await apiRequest("/api/super/projects" + buildQuery(query));
    const rows = Array.isArray(data.projects) ? data.projects : [];
    state.projects = rows;
    const meta = data.meta || {};
    if (el.projectsMeta) {
      el.projectsMeta.textContent = `Showing ${meta.returned || rows.length} of ${meta.count || rows.length} project${Number(meta.count || rows.length) === 1 ? "" : "s"}`;
    }
    if (!rows.length) {
      renderEmpty(el.projectsBody, 7, "No projects found.");
      return;
    }
    renderRowsWithFragment(
      el.projectsBody,
      rows.map((project) => {
        const tr = document.createElement("tr");
        const status = String(project.status || "PENDING").toUpperCase();
        const displayStatus = status === "REJECTED" ? "PENDING" : status;
        tr.appendChild(createTableCell(project.title || "-"));
        tr.appendChild(createTableCell(project.churchName || "-"));
        tr.appendChild(createTableCell(project.fundName || project.fundCode || "-"));
        tr.appendChild(createTableCell(formatProjectTargetAmount(project.targetAmount)));
        tr.appendChild(createTableCell(formatMoney(project.raisedAmount || 0)));
        tr.appendChild(createTableCellWithBadge(displayStatus.toLowerCase(), displayStatus));
        const actionsTd = document.createElement("td");
        actionsTd.className = "actions-cell";
        if (projectImages(project).length) {
          actionsTd.appendChild(createDatasetButton("Pictures", { projectAction: "pictures", id: project.id }, "btn ghost"));
        }
        actionsTd.appendChild(createDatasetButton("Review", { projectAction: "review", id: project.id }, "btn ghost"));
        tr.appendChild(actionsTd);
        return tr;
      })
    );
  }

  function getProjectReviewCriteria() {
    return {
      pictures: !!el.projectCriteriaPictures?.checked,
      details: !!el.projectCriteriaDetails?.checked,
      target: !!el.projectCriteriaTarget?.checked,
      fund: !!el.projectCriteriaFund?.checked,
      publicFit: !!el.projectCriteriaPublicFit?.checked,
    };
  }

  function setProjectReviewCriteria(criteria) {
    const value = criteria && typeof criteria === "object" ? criteria : {};
    if (el.projectCriteriaPictures) el.projectCriteriaPictures.checked = !!value.pictures;
    if (el.projectCriteriaDetails) el.projectCriteriaDetails.checked = !!value.details;
    if (el.projectCriteriaTarget) el.projectCriteriaTarget.checked = !!value.target;
    if (el.projectCriteriaFund) el.projectCriteriaFund.checked = !!value.fund;
    if (el.projectCriteriaPublicFit) el.projectCriteriaPublicFit.checked = !!value.publicFit;
  }

  function formatProjectTargetAmount(value) {
    const amount = Number(value || 0);
    return Number.isFinite(amount) && amount > 0 ? formatMoney(amount) : "Open-ended";
  }

  function projectImages(project) {
    const raw = Array.isArray(project?.imageUrls) ? project.imageUrls : [];
    const urls = [project?.coverImageUrl, ...raw]
      .map((item) => String(item || "").trim())
      .filter(Boolean);
    return Array.from(new Set(urls)).slice(0, 8);
  }

  function openProjectPicturePreview(title, urls, startIndex = 0) {
    const pictures = Array.from(new Set((Array.isArray(urls) ? urls : []).map((item) => String(item || "").trim()).filter(Boolean)));
    if (!pictures.length) {
      toast("No project pictures to preview.", "info");
      return;
    }
    let index = Math.min(Math.max(Number(startIndex) || 0, 0), pictures.length - 1);
    const dialog = document.createElement("dialog");
    dialog.className = "confirm-dialog project-picture-preview-dialog";
    const card = document.createElement("div");
    card.className = "confirm-card project-picture-preview-card";
    const head = document.createElement("div");
    head.className = "dialog-head project-picture-preview-head";
    const copy = document.createElement("div");
    const kicker = document.createElement("p");
    kicker.className = "page-kicker";
    kicker.textContent = "Project pictures";
    const heading = document.createElement("h3");
    heading.textContent = title || "Project pictures";
    const meta = document.createElement("p");
    meta.className = "meta-line";
    copy.append(kicker, heading, meta);
    const close = document.createElement("button");
    close.type = "button";
    close.className = "btn ghost";
    close.textContent = "Close";
    close.addEventListener("click", () => dialog.close("close"));
    head.append(copy, close);

    const stage = document.createElement("div");
    stage.className = "project-picture-preview-stage";
    const image = document.createElement("img");
    image.alt = "Project picture preview";
    stage.appendChild(image);
    const thumbs = document.createElement("div");
    thumbs.className = "project-picture-preview-thumbs";

    function render() {
      image.src = pictures[index];
      meta.textContent = `${index + 1} of ${pictures.length}${index === 0 ? " - cover picture" : ""}`;
      thumbs.replaceChildren(
        ...pictures.map((url, thumbIndex) => {
          const button = document.createElement("button");
          button.type = "button";
          button.className = `project-picture-preview-thumb${thumbIndex === index ? " is-active" : ""}`;
          button.setAttribute("aria-label", thumbIndex === 0 ? "Preview cover picture" : `Preview picture ${thumbIndex + 1}`);
          button.addEventListener("click", () => {
            index = thumbIndex;
            render();
          });
          const thumb = document.createElement("img");
          thumb.src = url;
          thumb.alt = thumbIndex === 0 ? "Cover picture" : `Project picture ${thumbIndex + 1}`;
          button.appendChild(thumb);
          return button;
        })
      );
    }

    card.append(head, stage, thumbs);
    dialog.appendChild(card);
    document.body.appendChild(dialog);
    dialog.addEventListener("close", () => dialog.remove(), { once: true });
    render();
    try {
      if (typeof dialog.showModal === "function") dialog.showModal();
      else dialog.setAttribute("open", "open");
    } catch (_err) {
      dialog.setAttribute("open", "open");
    }
  }

  function openProjectReview(projectId) {
    const project = state.projects.find((item) => item.id === projectId);
    if (!project) {
      toast("Project not found.", "error");
      return;
    }
    state.selectedProjectId = project.id;
    const status = String(project.status || "PENDING").toUpperCase();
    const displayStatus = status === "REJECTED" ? "PENDING" : status;
    if (el.projectReviewTitle) el.projectReviewTitle.textContent = project.title || "Review project";
    if (el.projectReviewMeta) {
      const timeline = project.endsAt ? ` · Target ${formatDate(project.endsAt)}` : "";
      el.projectReviewMeta.textContent = `${project.churchName || "Church"} · ${project.fundName || project.fundCode || "No fund"} · ${formatDate(project.createdAt)}${timeline}`;
    }
    if (el.projectReviewChurch) el.projectReviewChurch.textContent = project.churchName || "-";
    if (el.projectReviewFund) el.projectReviewFund.textContent = project.fundName || project.fundCode || "-";
    const hasTargetAmount = Number(project.targetAmount || 0) > 0;
    if (el.projectReviewTarget) el.projectReviewTarget.textContent = formatProjectTargetAmount(project.targetAmount);
    if (el.projectReviewRaised) el.projectReviewRaised.textContent = formatMoney(project.raisedAmount || 0);
    if (el.projectReviewVisibility) el.projectReviewVisibility.textContent = project.visibility || "PUBLIC";
    if (el.projectReviewStatus) el.projectReviewStatus.textContent = displayStatus;
    if (el.projectReviewSummary) el.projectReviewSummary.textContent = project.summary || "-";
    if (el.projectReviewStory) el.projectReviewStory.textContent = project.story || "-";
    if (el.projectReviewComment) el.projectReviewComment.value = project.reviewComment || "";
    setProjectReviewCriteria(project.reviewCriteria);
    if (el.projectReviewGallery) {
      const urls = projectImages(project);
      if (!urls.length) {
        el.projectReviewGallery.innerHTML = `<div class="project-review-empty">No pictures uploaded yet.</div>`;
      } else {
        el.projectReviewGallery.replaceChildren(
          ...urls.map((url, index) => {
            const tile = document.createElement("button");
            tile.type = "button";
            tile.className = `project-review-image${index === 0 ? " is-cover" : ""}`;
            tile.title = index === 0 ? "Preview cover picture" : "Preview picture";
            tile.addEventListener("click", () => openProjectPicturePreview(project.title || "Project pictures", urls, index));
            const img = document.createElement("img");
            img.src = url;
            img.alt = index === 0 ? `${project.title || "Project"} cover picture` : `${project.title || "Project"} picture ${index + 1}`;
            img.loading = "lazy";
            tile.appendChild(img);
            return tile;
          })
        );
      }
    }
    const locked = status === "APPROVED" || status === "ARCHIVED";
    el.projectReviewForm?.classList.toggle("is-locked", locked);
    if (el.projectReviewLockNotice) {
      el.projectReviewLockNotice.classList.toggle("hidden", !locked);
      el.projectReviewLockNotice.textContent =
        status === "APPROVED"
          ? "This project is approved and locked. Ask the church to submit a new revision if details need to change."
          : "This project is archived and locked.";
    }
    [
      el.projectReviewComment,
      el.projectCriteriaPictures,
      el.projectCriteriaDetails,
      el.projectCriteriaTarget,
      el.projectCriteriaFund,
      el.projectCriteriaPublicFit,
    ].forEach((field) => {
      if (field) field.disabled = locked;
    });
    if (el.projectCriteriaTarget) {
      el.projectCriteriaTarget.disabled = locked || !hasTargetAmount;
      if (!hasTargetAmount) el.projectCriteriaTarget.checked = false;
      const label = el.projectCriteriaTarget.closest("label");
      if (label) {
        label.classList.toggle("is-muted", !hasTargetAmount);
        const textNode = Array.from(label.childNodes).find((node) => node.nodeType === Node.TEXT_NODE);
        if (textNode) textNode.textContent = hasTargetAmount ? " Target amount makes sense" : " No target set - open-ended project";
      }
    }
    if (el.projectReviewApproveBtn) el.projectReviewApproveBtn.disabled = locked || status === "APPROVED";
    if (el.projectReviewRejectBtn) el.projectReviewRejectBtn.disabled = locked;
    if (el.projectReviewArchiveBtn) {
      el.projectReviewArchiveBtn.classList.toggle("hidden", status !== "APPROVED");
      el.projectReviewArchiveBtn.disabled = status === "ARCHIVED";
    }
    if (el.projectReviewDialog?.showModal) el.projectReviewDialog.showModal();
  }

  async function updateProjectStatus(projectId, action, options = {}) {
    const verb = String(action || "").toLowerCase();
    if (!projectId || !verb) return;
    const reviewComment = String(options.reviewComment || "").trim();
    if (verb === "reject" && !reviewComment) {
      toast("Write a comment so the church knows what to fix.", "error");
      return;
    }
    await apiRequest(`/api/super/projects/${encodeURIComponent(projectId)}`, {
      method: "PATCH",
      body: {
        action: verb,
        reviewComment,
        reviewCriteria: options.reviewCriteria || {},
      },
    });
    toast("Project updated.", "success");
    if (el.projectReviewDialog?.open) el.projectReviewDialog.close("ok");
    if (el.projectStatusSelect && el.projectStatusSelect.value === "PENDING" && ["approve", "archive"].includes(verb)) {
      el.projectStatusSelect.value = "";
    }
    await loadProjects();
  }

  function submitProjectReview(action) {
    const projectId = state.selectedProjectId;
    if (!projectId) return;
    void updateProjectStatus(projectId, action, {
      reviewComment: el.projectReviewComment?.value || "",
      reviewCriteria: getProjectReviewCriteria(),
    });
  }

  function formOrganizerLabel(value) {
    const text = String(value || "").trim();
    if (!text) return "-";
    return text.replace(/_/g, " ").toLowerCase().replace(/\b\w/g, (letter) => letter.toUpperCase());
  }

  function formOrganizerBadgeClass(value) {
    const text = String(value || "").trim().toUpperCase();
    if (text === "APPROVED" || text === "READY" || text === "LOW") return "active";
    if (text === "REQUESTED" || text === "REVIEW_REQUIRED" || text === "MEDIUM") return "pending";
    if (text === "PAUSED" || text === "HIGH") return "inactive";
    return "failed";
  }

  function formOrganizerContactLine(organizer) {
    return [organizer?.contactName, organizer?.contactEmail, organizer?.contactPhone].filter(Boolean).join(" | ") || "-";
  }

  function formOrganizerLocationLine(organizer) {
    return [organizer?.city, organizer?.country].filter(Boolean).join(", ") || organizer?.country || "-";
  }

  function renderFormOrganizerDetailPlaceholder(message = "Select an organizer to review.") {
    if (el.formOrganizerDetailTitle) el.formOrganizerDetailTitle.textContent = "Organizer review";
    if (el.formOrganizerDetailMeta) el.formOrganizerDetailMeta.textContent = message;
    [el.formOrganizerStatusBadge, el.formOrganizerPayoutBadge, el.formOrganizerRiskBadge].forEach((node) => {
      if (!node) return;
      node.className = "badge pending";
      node.textContent = "-";
    });
    if (el.formOrganizerContactSummary) el.formOrganizerContactSummary.textContent = "-";
    if (el.formOrganizerBankSummary) el.formOrganizerBankSummary.textContent = "-";
    if (el.formOrganizerActivitySummary) el.formOrganizerActivitySummary.textContent = "-";
    if (el.formOrganizerRiskSelect) el.formOrganizerRiskSelect.value = "MEDIUM";
    if (el.formOrganizerPayoutSelect) el.formOrganizerPayoutSelect.value = "REVIEW_REQUIRED";
    if (el.formOrganizerVerificationNotes) el.formOrganizerVerificationNotes.value = "";
    if (el.formOrganizerRequiredControls) el.formOrganizerRequiredControls.value = "";
    if (el.formOrganizerPublicLink) {
      el.formOrganizerPublicLink.removeAttribute("href");
      el.formOrganizerPublicLink.classList.add("hidden");
    }
    renderEmpty(el.formOrganizerFormsBody, 6, "No forms selected.");
    renderEmpty(el.formOrganizerSubmissionsBody, 6, "No submissions selected.");
    renderEmpty(el.formOrganizerAuditBody, 5, "No review history yet.");
  }

  function renderFormOrganizerDetail(data = {}) {
    const organizer = data.organizer || null;
    if (!organizer) {
      renderFormOrganizerDetailPlaceholder();
      return;
    }

    if (el.formOrganizerDetailTitle) el.formOrganizerDetailTitle.textContent = organizer.name || "Organizer review";
    if (el.formOrganizerDetailMeta) {
      el.formOrganizerDetailMeta.textContent = [
        formOrganizerLabel(organizer.organizationType),
        formOrganizerLocationLine(organizer),
        organizer.slug ? `/${organizer.slug}` : "",
      ].filter(Boolean).join(" | ");
    }
    const badgePairs = [
      [el.formOrganizerStatusBadge, organizer.status],
      [el.formOrganizerPayoutBadge, organizer.payoutStatus],
      [el.formOrganizerRiskBadge, organizer.riskLevel],
    ];
    badgePairs.forEach(([node, value]) => {
      if (!node) return;
      node.className = `badge ${formOrganizerBadgeClass(value)}`;
      node.textContent = formOrganizerLabel(value);
    });
    if (el.formOrganizerContactSummary) el.formOrganizerContactSummary.textContent = formOrganizerContactLine(organizer);
    if (el.formOrganizerBankSummary) {
      const bank = [
        organizer.bankName || "",
        organizer.bankAccountName ? `holder ${organizer.bankAccountName}` : "",
        organizer.bankAccountLast4 ? `ending ${organizer.bankAccountLast4}` : "",
      ].filter(Boolean);
      el.formOrganizerBankSummary.textContent = bank.join(" | ") || "Bank account not captured";
    }
    if (el.formOrganizerActivitySummary) {
      el.formOrganizerActivitySummary.textContent =
        `${formatCount(organizer.formCount)} form${organizer.formCount === 1 ? "" : "s"} | ` +
        `${formatCount(organizer.submissionCount)} submission${organizer.submissionCount === 1 ? "" : "s"} | ` +
        `${formatCount(organizer.paymentReviewCount)} payment review`;
    }
    if (el.formOrganizerRiskSelect) el.formOrganizerRiskSelect.value = organizer.riskLevel || "MEDIUM";
    if (el.formOrganizerPayoutSelect) el.formOrganizerPayoutSelect.value = organizer.payoutStatus || "REVIEW_REQUIRED";
    if (el.formOrganizerVerificationNotes) el.formOrganizerVerificationNotes.value = organizer.verificationNotes || "";
    if (el.formOrganizerRequiredControls) {
      const controls = Array.isArray(organizer.requiredControls) ? organizer.requiredControls : [];
      el.formOrganizerRequiredControls.value = controls.join("\n");
    }
    if (el.formOrganizerPublicLink) {
      if (organizer.publicUrl) {
        el.formOrganizerPublicLink.href = organizer.publicUrl;
        el.formOrganizerPublicLink.classList.remove("hidden");
      } else {
        el.formOrganizerPublicLink.removeAttribute("href");
        el.formOrganizerPublicLink.classList.add("hidden");
      }
    }

    const forms = Array.isArray(data.forms) ? data.forms : [];
    if (!forms.length) {
      renderEmpty(el.formOrganizerFormsBody, 6, "No organizer forms yet.");
    } else {
      renderRowsWithFragment(
        el.formOrganizerFormsBody,
        forms.map((form) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(form.title || "-"));
          tr.appendChild(createTableCell(form.slug || "-"));
          tr.appendChild(createTableCell(formOrganizerLabel(form.status)));
          tr.appendChild(createTableCell(`${form.currency || "ZAR"} ${Number(form.amount || 0).toFixed(2)}`));
          tr.appendChild(createTableCell(formatCount(form.submissionCount || 0)));
          tr.appendChild(createTableCell(formatDate(form.updatedAt)));
          return tr;
        })
      );
    }

    const submissions = Array.isArray(data.submissions) ? data.submissions : [];
    if (!submissions.length) {
      renderEmpty(el.formOrganizerSubmissionsBody, 6, "No submissions yet.");
    } else {
      renderRowsWithFragment(
        el.formOrganizerSubmissionsBody,
        submissions.map((submission) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(submission.fullName || "-"));
          tr.appendChild(createTableCell(submission.formTitle || "-"));
          tr.appendChild(createTableCell(`${submission.currency || "ZAR"} ${Number(submission.amount || 0).toFixed(2)}`));
          tr.appendChild(createTableCell(formOrganizerLabel(submission.paymentStatus || submission.status)));
          tr.appendChild(createTableCell(submission.receiptReference || "-"));
          tr.appendChild(createTableCell(formatDate(submission.createdAt)));
          return tr;
        })
      );
    }

    const auditLogs = Array.isArray(data.auditLogs) ? data.auditLogs : [];
    if (!auditLogs.length) {
      renderEmpty(el.formOrganizerAuditBody, 5, "No review history yet.");
    } else {
      renderRowsWithFragment(
        el.formOrganizerAuditBody,
        auditLogs.map((log) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(formatDate(log.createdAt)));
          tr.appendChild(createTableCell(log.actorEmail || "-"));
          tr.appendChild(createTableCell(log.action || "-"));
          tr.appendChild(createTableCell([log.fromStatus, log.toStatus].filter(Boolean).join(" -> ") || "-"));
          tr.appendChild(createTableCell(log.note || "-"));
          return tr;
        })
      );
    }
  }

  async function loadFormOrganizerDetail(organizerId) {
    const id = String(organizerId || state.selectedFormOrganizerId || "").trim();
    if (!id) {
      state.selectedFormOrganizerDetail = null;
      renderFormOrganizerDetailPlaceholder();
      return;
    }
    state.selectedFormOrganizerId = id;
    renderSkeletonRows(el.formOrganizerFormsBody, 6, 3);
    renderSkeletonRows(el.formOrganizerSubmissionsBody, 6, 3);
    renderSkeletonRows(el.formOrganizerAuditBody, 5, 3);
    const data = await apiRequest(`/api/super/form-organizers/${encodeURIComponent(id)}`);
    state.selectedFormOrganizerDetail = data;
    renderFormOrganizerDetail(data);
  }

  async function loadFormOrganizers() {
    renderSkeletonRows(el.formOrganizersBody, 7, 6);
    if (el.formOrganizersMeta) el.formOrganizersMeta.textContent = "Loading form organizers...";
    const query = {
      status: el.formOrganizerStatusSelect?.value || "",
      search: el.formOrganizerSearchInput?.value || "",
      limit: Number(el.formOrganizerLimitInput?.value || 100),
      offset: 0,
    };
    state.formOrganizerFilters = query;
    const data = await apiRequest("/api/super/form-organizers" + buildQuery(query));
    const rows = Array.isArray(data.organizers) ? data.organizers : [];
    const meta = data.meta || {};
    state.formOrganizers = rows;
    if (el.formOrganizersMeta) {
      el.formOrganizersMeta.textContent = `Showing ${meta.returned || rows.length} of ${meta.count || rows.length} organizer${Number(meta.count || rows.length) === 1 ? "" : "s"}`;
    }
    if (!rows.length) {
      renderEmpty(el.formOrganizersBody, 7, "No form organizers found.");
      state.selectedFormOrganizerId = "";
      renderFormOrganizerDetailPlaceholder("No organizer requests found.");
      return;
    }

    if (!state.selectedFormOrganizerId || !rows.some((row) => row.id === state.selectedFormOrganizerId)) {
      state.selectedFormOrganizerId = rows[0].id;
    }

    renderRowsWithFragment(
      el.formOrganizersBody,
      rows.map((organizer) => {
        const tr = document.createElement("tr");
        tr.className = organizer.id === state.selectedFormOrganizerId ? "is-selected" : "";
        const nameTd = document.createElement("td");
        const name = document.createElement("div");
        name.className = "super-workspace-data-value";
        name.textContent = organizer.name || "-";
        const slug = document.createElement("div");
        slug.className = "meta-line";
        slug.textContent = organizer.slug ? `/${organizer.slug}` : "-";
        nameTd.append(name, slug);
        tr.appendChild(nameTd);
        tr.appendChild(createTableCell(formOrganizerContactLine(organizer)));
        tr.appendChild(createTableCell(`${formatCount(organizer.formCount)} forms | ${formatCount(organizer.submissionCount)} submissions`));
        tr.appendChild(createTableCellWithBadge(formOrganizerBadgeClass(organizer.riskLevel), formOrganizerLabel(organizer.riskLevel)));
        tr.appendChild(createTableCellWithBadge(formOrganizerBadgeClass(organizer.payoutStatus), formOrganizerLabel(organizer.payoutStatus)));
        tr.appendChild(createTableCell(formatDate(organizer.createdAt)));
        const actionsTd = document.createElement("td");
        actionsTd.className = "actions-cell";
        actionsTd.appendChild(createDatasetButton("Review", { formOrganizerAction: "review", id: organizer.id }, "btn ghost"));
        tr.appendChild(actionsTd);
        return tr;
      })
    );

    await loadFormOrganizerDetail(state.selectedFormOrganizerId);
  }

  function readFormOrganizerReviewPayload(statusOverride = "", payoutOverride = "", note = "") {
    const controls = String(el.formOrganizerRequiredControls?.value || "")
      .split(/\n+/)
      .map((item) => item.trim())
      .filter(Boolean);
    const body = {
      riskLevel: el.formOrganizerRiskSelect?.value || "MEDIUM",
      payoutStatus: payoutOverride || el.formOrganizerPayoutSelect?.value || "REVIEW_REQUIRED",
      verificationNotes: String(el.formOrganizerVerificationNotes?.value || "").trim(),
      requiredControls: controls,
    };
    if (statusOverride) body.status = statusOverride;
    if (note) body.note = note;
    return body;
  }

  async function submitFormOrganizerReview(statusOverride = "", options = {}) {
    const id = String(state.selectedFormOrganizerId || "").trim();
    if (!id) {
      toast("Select an organizer first.", "error");
      return;
    }

    let note = "";
    if (options.prompt) {
      note = await promptAction({
        title: options.title || "Review organizer",
        body: options.body || "Add a review note for the audit trail.",
        label: options.label || "Review note",
        value: options.value || el.formOrganizerVerificationNotes?.value || "",
        okLabel: options.okLabel || "Continue",
        okVariant: options.okVariant || "primary",
        multiline: true,
      });
      if (note === null) return;
      note = String(note || "").trim();
      if (options.required && !note) {
        toast("A review note is required.", "error");
        return;
      }
    }

    const body = readFormOrganizerReviewPayload(statusOverride, options.payoutStatus || "", note);
    if (statusOverride === "APPROVED" && !body.verificationNotes) body.verificationNotes = note;
    if (statusOverride === "PAUSED" && note && !body.requiredControls.length) body.requiredControls = [note];
    if (statusOverride === "REJECTED" && note && !body.verificationNotes) body.verificationNotes = note;
    body.action = options.action || (statusOverride ? `organizer_${statusOverride.toLowerCase()}` : "organizer_review_saved");

    if (options.confirm) {
      const confirmed = await confirmAction({
        title: options.title || "Confirm organizer review",
        body: options.confirmBody || "Update this organizer review?",
        okLabel: options.confirmLabel || "Update",
        okVariant: options.okVariant || "primary",
      });
      if (!confirmed) return;
    }

    await apiRequest(`/api/super/form-organizers/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body,
    });
    toast("Organizer review saved.", "success");
    if (
      statusOverride &&
      statusOverride !== "REQUESTED" &&
      el.formOrganizerStatusSelect &&
      el.formOrganizerStatusSelect.value === "REQUESTED"
    ) {
      el.formOrganizerStatusSelect.value = "";
    }
    await loadFormOrganizers();
    await loadFormOrganizerDetail(id);
  }

  function findFund(id) {
    return state.funds.find((fund) => fund.id === id) || null;
  }

  async function openFundQr(fundId) {
    const fund = findFund(fundId);
    if (!fund) {
      toast("Fund not found", "error");
      return;
    }

    const data = await apiRequest(
      "/api/super/qr" +
        buildQuery({
          churchId: fund.churchId,
          fundId: fund.id,
        })
    );

    el.qrChurchName.value = data?.church?.name || fund.churchName || "";
    el.qrFundName.value = data?.fund?.name || fund.name || "";
    el.qrPayload.value = JSON.stringify(data?.qrPayload || {}, null, 2);
    el.qrDeepLink.value = data?.deepLink || "";
    el.qrWebLink.value = data?.webLink || "";

    if (el.qrDialog && typeof el.qrDialog.showModal === "function") {
      el.qrDialog.showModal();
    }
  }

  async function editFund(fundId) {
    const fund = findFund(fundId);
    if (!fund) {
      toast("Fund not found", "error");
      return;
    }

    const form = await promptFormAction({
      title: "Edit fund",
      body: "Update the fund name and code in one form.",
      mode: "Funds",
      okLabel: "Save fund",
      values: {
        name: fund.name || "",
        code: fund.code || "",
      },
      fields: [
        { label: "Fund name", name: "name", placeholder: "General Offering", required: true },
        { label: "Fund code", name: "code", placeholder: "general", required: true },
      ],
    });
    if (!form) return;
    const trimmedName = String(form.name || "").trim();
    if (!trimmedName) {
      toast("Fund name is required", "error");
      return;
    }

    const trimmedCode = String(form.code || "").trim().toLowerCase();
    if (!trimmedCode) {
      toast("Fund code is required", "error");
      return;
    }

    await apiRequest(`/api/super/funds/${encodeURIComponent(fundId)}`, {
      method: "PATCH",
      body: { name: trimmedName, code: trimmedCode },
    });
    toast("Fund updated", "success");
    await loadFunds();
  }

  async function toggleFund(fundId, currentlyActive) {
    const fund = findFund(fundId);
    if (!fund) {
      toast("Fund not found", "error");
      return;
    }

    const willActivate = !currentlyActive;
    const confirmed = await confirmAction({
      title: willActivate ? "Enable fund" : "Disable fund",
      body: `${willActivate ? "Enable" : "Disable"} fund "${fund.name || fund.code || fund.id}"?`,
      okLabel: willActivate ? "Enable fund" : "Disable fund",
      okVariant: "primary",
    });
    if (!confirmed) return;

    await apiRequest(`/api/super/funds/${encodeURIComponent(fundId)}`, {
      method: "PATCH",
      body: { active: willActivate },
    });
    toast(`Fund ${willActivate ? "enabled" : "disabled"}`, "success");
    await loadFunds();
  }

  async function requestMemberPasswordReset(memberId) {
    const id = String(memberId || "").trim();
    if (!id) return;

    const confirmed = await confirmAction({
      title: "Send password reset",
      body: "Send a password reset code to this member by email?",
      okLabel: "Send reset",
      okVariant: "primary",
    });
    if (!confirmed) return;

    try {
      const result = await apiRequest(`/api/super/members/${encodeURIComponent(id)}/password-reset`, { method: "POST" });
      toast(`Reset email sent to ${result.email || "member"} (${result.provider || "email"})`, "success");
    } catch (err) {
      toast(err?.message || "Failed to send reset email", "error");
    }
  }

  async function saveMemberDateOfBirth(memberId, dateOfBirthValue) {
    const id = String(memberId || "").trim();
    if (!id) return;

    const trimmed = String(dateOfBirthValue || "").trim();
    const body = { dateOfBirth: trimmed || null };

    const result = await apiRequest(`/api/super/members/${encodeURIComponent(id)}/date-of-birth`, {
      method: "PATCH",
      body,
    });
    const savedDob = formatDateOfBirth(result?.member?.dateOfBirth);
    toast(`Date of birth updated: ${savedDob}`, "success");
    await loadMembers();
  }

  function openMemberDateOfBirthDialog(member) {
    if (!el.memberDobDialog || typeof el.memberDobDialog.showModal !== "function") {
      toast("DOB dialog is not available in this browser.", "error");
      return;
    }

    const id = String(member?.id || "").trim();
    if (!id) {
      toast("Invalid member selected.", "error");
      return;
    }

    const fullName = String(member?.fullName || "Member").trim() || "Member";
    const rawDateOfBirth =
      typeof member.dateOfBirth === "string"
        ? member.dateOfBirth
        : (typeof member.date_of_birth === "string" ? member.date_of_birth : "");
    const normalizedDob = formatDateOfBirth(rawDateOfBirth);

    state.memberActionsMemberId = id;
    if (el.memberDobDialogTitle) el.memberDobDialogTitle.textContent = `Edit DOB: ${fullName}`;
    if (el.memberDobDialogMeta) el.memberDobDialogMeta.textContent = "Use date picker or clear to remove DOB.";
    if (el.memberDobDialogInput) {
      el.memberDobDialogInput.value = normalizedDob && normalizedDob !== "-" ? normalizedDob : "";
    }
    if (el.memberDobDialogSaveBtn) {
      el.memberDobDialogSaveBtn.disabled = false;
      el.memberDobDialogSaveBtn.textContent = "Save DOB";
    }
    el.memberDobDialog.showModal();
    if (el.memberDobDialogInput) {
      setTimeout(() => el.memberDobDialogInput.focus(), 20);
    }
  }

  async function saveMemberRole(memberId, roleValue) {
    const id = String(memberId || "").trim();
    if (!id) return;

    const role = String(roleValue || "")
      .trim()
      .toLowerCase();
    if (!["member", "admin", "accountant"].includes(role)) {
      throw new Error("Role must be member, admin, or accountant.");
    }

    const result = await apiRequest(`/api/super/members/${encodeURIComponent(id)}/role`, {
      method: "PATCH",
      body: { role },
    });
    toast(`Role updated to ${String(result?.member?.role || role).toUpperCase()}`, "success");
    await loadMembers();
  }

  function openMemberRoleDialog(member) {
    if (!el.memberRoleDialog || typeof el.memberRoleDialog.showModal !== "function") {
      toast("Role dialog is not available in this browser.", "error");
      return;
    }

    const id = String(member?.id || "").trim();
    if (!id) {
      toast("Invalid member selected.", "error");
      return;
    }

    const fullName = String(member?.fullName || "Member").trim() || "Member";
    const role = String(member?.role || "member").trim().toLowerCase() || "member";

    state.memberActionsMemberId = id;
    if (el.memberRoleDialogTitle) el.memberRoleDialogTitle.textContent = `Change role: ${fullName}`;
    if (el.memberRoleDialogMeta) el.memberRoleDialogMeta.textContent = "Choose one role and save.";
    if (el.memberRoleDialogSelect) el.memberRoleDialogSelect.value = role;
    if (el.memberRoleDialogSaveBtn) {
      el.memberRoleDialogSaveBtn.disabled = false;
      el.memberRoleDialogSaveBtn.textContent = "Save role";
    }
    el.memberRoleDialog.showModal();
    if (el.memberRoleDialogSelect) {
      setTimeout(() => el.memberRoleDialogSelect.focus(), 20);
    }
  }

  function memberById(memberId) {
    const id = String(memberId || "").trim();
    if (!id) return null;
    return state.memberRows.find((member) => member?.id === id) || null;
  }

  function clearMemberActionsDialogState() {
    state.memberActionsMemberId = "";
    if (el.memberActionsDeleteBtn) {
      el.memberActionsDeleteBtn.disabled = true;
      el.memberActionsDeleteBtn.setAttribute("title", "Select a member first.");
    }
  }

  function openMemberActionsDialog(member) {
    if (!el.memberActionsDialog || typeof el.memberActionsDialog.showModal !== "function") {
      toast("Member actions dialog is not available in this browser.", "error");
      return;
    }

    const id = String(member?.id || "").trim();
    if (!id) {
      toast("Invalid member selected.", "error");
      return;
    }

    const fullName = String(member?.fullName || "Member").trim() || "Member";
    const role = String(member?.role || "member").trim().toLowerCase() || "member";
    const roleLabel = role.toUpperCase();
    const phone = String(member?.phone || "").trim() || "-";
    const email = String(member?.email || "").trim() || "-";
    const inactiveLabel = formatInactiveFor(member?.inactiveSeconds || 0);
    const inactiveYears = Number(member?.inactiveYears || 0);
    const canDeleteForInactivity = role === "member" && inactiveYears >= 1;

    state.memberActionsMemberId = id;

    if (el.memberActionsTitle) el.memberActionsTitle.textContent = fullName;
    if (el.memberActionsMeta) {
      el.memberActionsMeta.textContent = `Phone: ${phone} | Email: ${email} | Inactive: ${inactiveLabel}`;
    }
    if (el.memberActionsRoleBadge) {
      el.memberActionsRoleBadge.textContent = roleLabel;
      el.memberActionsRoleBadge.dataset.role = role;
    }
    if (el.memberActionsDeleteBtn) {
      el.memberActionsDeleteBtn.disabled = !canDeleteForInactivity;
      if (canDeleteForInactivity) {
        el.memberActionsDeleteBtn.removeAttribute("title");
      } else if (role !== "member") {
        el.memberActionsDeleteBtn.setAttribute("title", "Only role=member can be deleted.");
      } else {
        el.memberActionsDeleteBtn.setAttribute("title", "Member must be inactive for at least 1 year.");
      }
    }

    el.memberActionsDialog.showModal();
  }

  function resetMemberEditDialogState() {
    state.memberEditMemberId = "";
    state.memberEditOriginal = null;
    if (el.memberEditDialogForm && typeof el.memberEditDialogForm.reset === "function") {
      el.memberEditDialogForm.reset();
    }
    if (el.memberEditSaveBtn) {
      el.memberEditSaveBtn.disabled = false;
      el.memberEditSaveBtn.textContent = "Save changes";
    }
    if (el.memberEditClearChurchBtn) {
      el.memberEditClearChurchBtn.disabled = false;
      el.memberEditClearChurchBtn.removeAttribute("title");
    }
  }

  function openMemberEditDialog(member) {
    if (!el.memberEditDialog || typeof el.memberEditDialog.showModal !== "function") {
      toast("Edit dialog is not available in this browser.", "error");
      return;
    }

    const id = String(member?.id || "").trim();
    if (!id) {
      toast("Invalid member selected.", "error");
      return;
    }

    const fullName = String(member?.fullName || "").trim();
    const phone = String(member?.phone || "").trim();
    const email = String(member?.email || "").trim();
    const churchJoinCode = String(member?.churchJoinCode || "").trim();
    const churchName = String(member?.churchName || "").trim();
    const role = String(member?.role || "member").trim().toLowerCase();
    const roleLabel = role ? role.toUpperCase() : "MEMBER";

    state.memberEditMemberId = id;
    state.memberEditOriginal = {
      fullName,
      phone,
      email,
      churchJoinCode,
      role,
    };

    if (el.memberEditDialogTitle) {
      el.memberEditDialogTitle.textContent = `Edit ${fullName || "member"}`;
    }
    if (el.memberEditDialogMeta) {
      const handoverNote = role === "admin" ? " Admin email changes update this church-admin login only." : "";
      if (churchName) {
        el.memberEditDialogMeta.textContent = `Current church: ${churchName}${churchJoinCode ? ` (${churchJoinCode})` : ""}.${handoverNote}`;
      } else {
        el.memberEditDialogMeta.textContent = `No church currently assigned.${handoverNote}`;
      }
    }
    if (el.memberEditRoleChip) {
      el.memberEditRoleChip.textContent = roleLabel;
      el.memberEditRoleChip.dataset.role = role || "member";
    }

    if (el.memberEditFullName) el.memberEditFullName.value = fullName;
    if (el.memberEditPhone) el.memberEditPhone.value = phone;
    if (el.memberEditEmail) el.memberEditEmail.value = email;
    if (el.memberEditChurchJoinCode) el.memberEditChurchJoinCode.value = churchJoinCode;
    if (el.memberEditRoleReadOnly) el.memberEditRoleReadOnly.value = roleLabel;

    const roleRequiresChurch = role === "admin" || role === "accountant";
    if (el.memberEditClearChurchBtn) {
      el.memberEditClearChurchBtn.disabled = roleRequiresChurch;
      if (roleRequiresChurch) {
        el.memberEditClearChurchBtn.title = "Admin/accountant must remain assigned to a church.";
      } else {
        el.memberEditClearChurchBtn.removeAttribute("title");
      }
    }

    el.memberEditDialog.showModal();
    if (el.memberEditFullName) {
      setTimeout(() => {
        el.memberEditFullName.focus();
        el.memberEditFullName.select();
      }, 20);
    }
  }

  async function saveMemberDetailsFromDialog() {
    const id = String(state.memberEditMemberId || "").trim();
    const original = state.memberEditOriginal || {};
    if (!id) {
      toast("No member selected.", "error");
      return;
    }

    const fullName = String(el.memberEditFullName?.value || "").trim();
    const phone = String(el.memberEditPhone?.value || "").trim();
    const email = String(el.memberEditEmail?.value || "").trim();
    const joinCodeInput = String(el.memberEditChurchJoinCode?.value || "").trim();

    if (!fullName) {
      toast("Full name is required.", "error");
      return;
    }

    const body = {};
    if (fullName !== String(original.fullName || "")) body.fullName = fullName;
    if (phone !== String(original.phone || "")) body.phone = phone || null;

    const originalEmailLower = String(original.email || "").trim().toLowerCase();
    const emailLower = email.toLowerCase();
    if (emailLower !== originalEmailLower) body.email = email || null;

    if (joinCodeInput) {
      const normalizedJoinCode = joinCodeInput.toUpperCase();
      if (normalizedJoinCode === "NONE") {
        body.churchJoinCode = null;
      } else if (normalizedJoinCode !== String(original.churchJoinCode || "").toUpperCase()) {
        body.churchJoinCode = normalizedJoinCode;
      }
    }

    if (!Object.keys(body).length) {
      toast("No changes detected.", "info");
      return;
    }

    if (el.memberEditSaveBtn) {
      el.memberEditSaveBtn.disabled = true;
      el.memberEditSaveBtn.textContent = "Saving...";
    }

    try {
      await apiRequest(`/api/super/members/${encodeURIComponent(id)}`, {
        method: "PATCH",
        body,
      });
      toast("Member details updated", "success");
      el.memberEditDialog?.close("ok");
      await loadMembers();
    } catch (err) {
      toast(err?.message || "Failed to update member details", "error");
    } finally {
      if (el.memberEditSaveBtn) {
        el.memberEditSaveBtn.disabled = false;
        el.memberEditSaveBtn.textContent = "Save changes";
      }
    }
  }

  async function deleteInactiveMember(member) {
    const id = String(member?.id || "").trim();
    if (!id) return;

    const role = String(member?.role || "member").trim().toLowerCase();
    const fullName = String(member?.fullName || "this member").trim();
    const inactiveYears = Number(member?.inactiveYears || 0);
    const inactiveLabel = formatInactiveFor(member?.inactiveSeconds || 0);

    if (role !== "member") {
      toast("Only role=member can be deleted here.", "error");
      return;
    }
    if (!Number.isFinite(inactiveYears) || inactiveYears < 1) {
      toast("Member must be inactive for at least 1 year before deletion.", "error");
      return;
    }

    const confirmed = await confirmAction({
      title: "Delete inactive member",
      body:
        `Delete ${fullName}?\n\n` +
        `This action is only allowed for inactive members with no payment history.\n` +
        `Inactive for: ${inactiveLabel}`,
      okLabel: "Delete member",
      okVariant: "danger",
    });
    if (!confirmed) return;

    try {
      await apiRequest(`/api/super/members/${encodeURIComponent(id)}?minInactiveYears=1`, {
        method: "DELETE",
      });
      toast("Inactive member deleted", "success");
      await loadMembers();
    } catch (err) {
      toast(err?.message || "Failed to delete member", "error");
    }
  }

  async function loadMembers() {
    renderSkeletonRows(el.membersBody, 10, 8);
    const query = {
      search: el.memberSearchInput?.value || "",
      role: el.memberRoleSelect?.value || "",
      churchId: el.memberChurchSelect?.value || "",
      limit: 100,
      offset: 0,
    };

    const data = await apiRequest("/api/super/members" + buildQuery(query));
    const rows = Array.isArray(data.members) ? data.members : [];
    state.memberRows = rows;

    if (!rows.length) {
      renderEmpty(el.membersBody, 10, "No members found.");
      return;
    }

    renderRowsWithFragment(
      el.membersBody,
      rows.map((member) => {
        const tr = document.createElement("tr");
        const role = String(member.role || "member").toUpperCase();
        const rawDateOfBirth =
          typeof member.dateOfBirth === "string"
            ? member.dateOfBirth
            : (typeof member.date_of_birth === "string" ? member.date_of_birth : "");
        const dateOfBirth = formatDateOfBirth(rawDateOfBirth);
        const lastActiveAt = member.lastActiveAt || member.lastSeenAt || null;
        const inactiveSeconds = Number(member.inactiveSeconds || 0);
        const inactiveYears = Number(member.inactiveYears || 0);
        const canDeleteForInactivity = String(member.role || "").toLowerCase() === "member" && inactiveYears >= 1;
        const deleteDisabledTitle =
          String(member.role || "").toLowerCase() !== "member"
            ? "Only role=member can be deleted."
            : "Member must be inactive for at least 1 year.";
        const nameTd = createTableCell(member.fullName || "-");
        nameTd.className = "super-member-name-cell";
        tr.appendChild(nameTd);
        tr.appendChild(createTableCell(member.phone || "-"));
        tr.appendChild(createTableCell(member.email || "-"));
        tr.appendChild(createTableCell(dateOfBirth || "-"));
        tr.appendChild(createTableCell(member.churchName || "-"));
        tr.appendChild(createTableCellWithBadge(role === "MEMBER" ? "pending" : "active", role));
        tr.appendChild(createTableCell(lastActiveAt ? formatDate(lastActiveAt) : "-"));
        tr.appendChild(createTableCellWithBadge(inactivityBadgeClass(inactiveSeconds), formatInactiveFor(inactiveSeconds)));
        tr.appendChild(createTableCell(formatDate(member.createdAt)));
        const actionsTd = document.createElement("td");
        actionsTd.className = "actions-cell member-actions-cell";
        actionsTd.appendChild(
          createDatasetButton(
            "Manage",
            { memberAction: "manage", id: member.id, canDelete: canDeleteForInactivity ? "1" : "0" },
            "btn ghost member-manage-btn",
            false,
            canDeleteForInactivity ? "Open member actions" : deleteDisabledTitle
          )
        );
        tr.appendChild(actionsTd);
        return tr;
      })
    );
  }

  async function loadLegalDocuments() {
    if (el.legalDocsMeta) el.legalDocsMeta.textContent = "Loading legal documents...";
    if (el.legalDocsBody) renderSkeletonRows(el.legalDocsBody, 3, 5);

    const data = await apiRequest("/api/super/legal-documents");
    const docs = Array.isArray(data.documents) ? data.documents : [];
    state.legalDocuments = docs;

    if (el.legalDocsMeta) {
      el.legalDocsMeta.textContent = docs.length ? `${docs.length} documents` : "No legal documents configured yet.";
    }
    if (el.settingsLegalDocsCount) {
      el.settingsLegalDocsCount.textContent = docs.length ? `${formatCount(docs.length)} live document${docs.length === 1 ? "" : "s"}` : "No documents configured";
    }

    if (!el.legalDocsBody) return;
    if (!docs.length) {
      renderEmpty(el.legalDocsBody, 5, "No legal documents found.");
      return;
    }

    renderRowsWithFragment(
      el.legalDocsBody,
      docs.map((doc) => {
        const tr = document.createElement("tr");
        const keyTd = document.createElement("td");
        const code = document.createElement("code");
        code.textContent = doc.key || "-";
        keyTd.appendChild(code);
        tr.appendChild(keyTd);
        tr.appendChild(createTableCell(doc.title || "-"));
        tr.appendChild(createTableCell(String(doc.version || "-")));
        tr.appendChild(createTableCell(formatDate(doc.updatedAt)));
        const actionsTd = document.createElement("td");
        actionsTd.className = "actions-cell";
        actionsTd.appendChild(createDatasetButton("Edit", { legalAction: "edit", key: doc.key }));
        tr.appendChild(actionsTd);
        return tr;
      })
    );
  }

  async function openLegalDocDialog(docKey) {
    const key = String(docKey || "").trim();
    if (!key) return;
    state.legalDocEditingKey = key;

    let documentData = null;
    try {
      const data = await apiRequest(`/api/super/legal-documents/${encodeURIComponent(key)}`);
      documentData = data.document || null;
    } catch (err) {
      // Allow creating/upserting new docs, but warn if not found.
      if (err?.status !== 404) throw err;
    }

    el.legalDocDialogTitle.textContent = `Edit: ${key}`;
    el.legalDocKeyInput.value = key;
    el.legalDocTitleInput.value = documentData?.title || "";
    el.legalDocBodyInput.value = documentData?.body || "";

    const metaParts = [];
    if (documentData?.version) metaParts.push(`Version ${documentData.version}`);
    if (documentData?.updatedAt) metaParts.push(`Updated ${formatDate(documentData.updatedAt)}`);
    if (documentData?.updatedBy) metaParts.push(`By ${documentData.updatedBy}`);
    el.legalDocDialogMeta.textContent = metaParts.length
      ? metaParts.join(" | ")
      : "Create or update website terms, privacy, and fee disclosures.";

    if (el.legalDocDialog && typeof el.legalDocDialog.showModal === "function") {
      el.legalDocDialog.showModal();
    }
  }

  async function saveLegalDocFromDialog() {
    const key = String(el.legalDocKeyInput?.value || state.legalDocEditingKey || "").trim();
    const title = String(el.legalDocTitleInput?.value || "").trim();
    const body = String(el.legalDocBodyInput?.value || "").trim();

    if (!key) {
      toast("Missing document key", "error");
      return;
    }
    if (!title) {
      toast("Title is required", "error");
      return;
    }
    if (!body) {
      toast("Body is required", "error");
      return;
    }

    await apiRequest(`/api/super/legal-documents/${encodeURIComponent(key)}`, {
      method: "PATCH",
      body: { title, body },
    });

    toast("Legal document saved", "success");
    el.legalDocDialog?.close("ok");
    await loadLegalDocuments();
  }

  async function loadSettings() {
    const data = await apiRequest("/api/super/settings");
    const settings = data.settings || {};
    const rate = settings.rateLimits || {};

    el.settingsEnvironment.textContent = settings.environment || "-";
    const providerWebhookUrl =
      settings.webhooks?.paymentNotifyUrl ||
      settings.webhooks?.providerNotifyUrl ||
      settings.webhooks?.["pay" + "fastNotifyUrl"] ||
      "";
    el.settingsWebhook.textContent = providerWebhookUrl ? "Configured" : "Not configured";
    el.settingsRateLimits.textContent = `Global: ${rate.globalMax || "-"} / ${rate.globalWindowMs || "-"}ms | Auth: ${rate.authMax || "-"} / ${rate.authWindowMs || "-"}ms`;
    el.settingsMaintenance.checked = !!settings.maintenanceMode;
    if (el.settingsMaintenanceStatus) {
      el.settingsMaintenanceStatus.textContent = settings.maintenanceMode ? "Maintenance is on (read-only)" : "Maintenance is off (read-only)";
    }
    renderSettingsPlatformTiers(settings.platformTiers || []);

    await loadLegalDocuments();
  }

  function renderSettingsPlatformTiers(tiers) {
    if (!el.settingsPlatformTiersGrid) return;
    const rows = Array.isArray(tiers) ? tiers : [];
    if (!rows.length) return;
    el.settingsPlatformTiersGrid.replaceChildren(
      ...rows.map((tier) => {
        const card = document.createElement("article");
        card.className = "settings-feature-card";

        const kicker = document.createElement("span");
        kicker.className = "settings-feature-kicker";
        kicker.textContent = tier.label || tier.code || "Tier";
        card.appendChild(kicker);

        const title = document.createElement("h3");
        title.textContent = tier.feeDisplay || "-";
        card.appendChild(title);

        const summary = document.createElement("p");
        summary.className = "meta-line settings-feature-value";
        const features = Array.isArray(tier.features) ? tier.features : [];
        summary.textContent = features.length ? features.join(", ") + "." : tier.summary || "";
        card.appendChild(summary);

        return card;
      })
    );
  }

  async function loadAuditLogs() {
    renderSkeletonRows(el.auditBody, 3, 3);
    const data = await apiRequest("/api/super/audit-logs");
    const rows = Array.isArray(data.logs) ? data.logs : [];

    if (!rows.length) {
      renderEmpty(el.auditBody, 5, "No audit logs available.");
      return;
    }

    renderRowsWithFragment(
      el.auditBody,
      rows.map((row) => {
        const tr = document.createElement("tr");
        tr.appendChild(createTableCell(formatDate(row.createdAt)));
        tr.appendChild(createTableCell(row.churchName || row.churchId || "-"));
        tr.appendChild(createTableCell(row.actor || "-"));
        tr.appendChild(createTableCell(row.action || "-"));
        tr.appendChild(createTableCell(row.targetId || row.targetType || "-"));
        return tr;
      })
    );
  }

  async function ensureTabLoaded(tab) {
    try {
      if (tab === "dashboard" || tab === "financial") {
        await loadDashboard();
        state.loaded[tab] = true;
        return;
      }

      if (tab === "analytics") {
        await loadAnalytics();
        state.loaded.analytics = true;
        return;
      }

      if (tab === "payouts") {
        await loadPayouts();
        state.loaded.payouts = true;
        return;
      }

      if (tab === "churches") {
        await loadChurches();
        if (state.selectedChurchId) {
          await loadChurchDetail(state.selectedChurchId);
          openChurchDetailDialog();
        } else {
          state.selectedChurchDetail = null;
        }
        state.loaded.churches = true;
        return;
      }

      if (tab === "projects") {
        if (!state.churches.length) await loadChurches();
        await loadProjects();
        state.loaded.projects = true;
        return;
      }

      if (tab === "formOrganizers") {
        await loadFormOrganizers();
        state.loaded.formOrganizers = true;
        return;
      }

      if (tab === "onboarding") {
        await loadOnboardingRequests();
        state.loaded.onboarding = true;
        return;
      }

      if (tab === "bookings") {
        await loadBookings();
        await loadCompanyJobs();
        if (!state.selectedJobId) resetJobForm();
        state.loaded.bookings = true;
        return;
      }

      if (tab === "jobs") {
        await loadJobs();
        if (!state.selectedJobId) resetJobForm();
        state.loaded.jobs = true;
        return;
      }

      if (tab === "transactions") {
        await loadFundsOptions();
        await loadTransactions();
        state.loaded.transactions = true;
        return;
      }

      if (tab === "funds") {
        await loadFunds();
        state.loaded.funds = true;
        return;
      }

      if (tab === "members") {
        await loadMembers();
        state.loaded.members = true;
        return;
      }

      if (tab === "settings") {
        await loadSettings();
        state.loaded.settings = true;
        return;
      }

      if (tab === "audit") {
        await loadAuditLogs();
        state.loaded.audit = true;
      }
    } catch (err) {
      if (err.status === 401) {
        performLogout();
        return;
      }
      if (err.status === 403) {
        performLogout("", "/admin/");
        return;
      }
      console.error(`[super/${tab}] load error`, err?.message || err, err?.stack);
      showInlineStatus(err?.message || "Failed to load data", "error");
      toast(err?.message || "Request failed", "error");
    }
  }

  function bindEvents() {
    if (el.themeToggleBtn) {
      el.themeToggleBtn.classList.add("hidden");
      el.themeToggleBtn.setAttribute("hidden", "");
    }

    el.sidebarToggleBtn?.addEventListener("click", () => {
      const open = !(el.appView && el.appView.classList.contains("sidebar-open"));
      setSidebarOpen(open);
    });

    el.sidebarCollapseBtn?.addEventListener("click", () => {
      setSidebarCollapsed(!el.appView.classList.contains("sidebar-collapsed"));
    });

    el.sidebarOverlay?.addEventListener("click", () => setSidebarOpen(false));

    el.navTabs?.addEventListener("click", (event) => {
      const target = event.target.closest(".nav-link[data-tab]");
      if (!target) return;
      const tab = target.getAttribute("data-tab");
      if (!tab) return;
      if (tab === "churches") {
        state.selectedChurchId = "";
        state.selectedChurchDetail = null;
      }
      activateTab(tab, true);
    });

    el.refreshBtn?.addEventListener("click", () => {
      void ensureTabLoaded(state.currentTab);
      void refreshOnboardingPendingBadge();
    });

    el.logoutBtn?.addEventListener("click", () => {
      performLogout();
    });

    el.applyDashFiltersBtn?.addEventListener("click", () => {
      void loadDashboard();
    });

    el.refreshAnalyticsBtn?.addEventListener("click", () => {
      void loadAnalytics();
    });

    el.refreshPayoutsBtn?.addEventListener("click", () => {
      void loadPayouts();
    });

    el.applyPayoutFiltersBtn?.addEventListener("click", () => {
      void loadPayouts();
    });

    el.payoutAnomalyStrip?.addEventListener("click", () => {
      if (el.payoutAnomaliesOnlyInput) el.payoutAnomaliesOnlyInput.checked = true;
      void loadPayouts();
    });

    el.analyticsDaysSelect?.addEventListener("change", () => {
      void loadAnalytics();
    });

    el.refreshBookingsBtn?.addEventListener("click", () => {
      void loadBookings();
    });

    el.applyBookingsFiltersBtn?.addEventListener("click", () => {
      void loadBookings();
    });

    const onDashboardTarget = (event) => {
      const targetEl = event.target.closest("[data-dashboard-target]");
      if (!targetEl) return;
      if (event.type === "keydown" && !["Enter", " "].includes(event.key)) return;
      if (event.type === "keydown") event.preventDefault();
      const target = targetEl.getAttribute("data-dashboard-target");
      const status = targetEl.getAttribute("data-dashboard-status");
      void openDashboardTarget(target, { status });
    };

    document.getElementById("panel-dashboard")?.addEventListener("click", onDashboardTarget);
    document.getElementById("panel-dashboard")?.addEventListener("keydown", onDashboardTarget);

    el.openCreateChurchBtn?.addEventListener("click", () => openChurchDialog(null));
    el.applyChurchFiltersBtn?.addEventListener("click", () => {
      void loadChurches();
    });

    el.applyProjectFiltersBtn?.addEventListener("click", () => {
      void loadProjects();
    });
    el.projectStatusSelect?.addEventListener("change", () => {
      void loadProjects();
    });
    el.projectsBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-project-action][data-id]");
      if (!actionEl) return;
      const action = actionEl.getAttribute("data-project-action");
      const id = actionEl.getAttribute("data-id");
      if (action === "pictures") {
        const project = state.projects.find((item) => String(item.id || "") === String(id || ""));
        openProjectPicturePreview(project?.title || "Project pictures", projectImages(project), 0);
        return;
      }
      if (action === "review") {
        openProjectReview(id);
        return;
      }
      void updateProjectStatus(id, action);
    });
    el.projectReviewApproveBtn?.addEventListener("click", () => submitProjectReview("approve"));
    el.projectReviewRejectBtn?.addEventListener("click", () => submitProjectReview("reject"));
    el.projectReviewArchiveBtn?.addEventListener("click", () => submitProjectReview("archive"));

    el.applyFormOrganizerFiltersBtn?.addEventListener("click", () => {
      void loadFormOrganizers();
    });
    el.formOrganizerStatusSelect?.addEventListener("change", () => {
      void loadFormOrganizers();
    });
    el.formOrganizersBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-form-organizer-action][data-id]");
      if (!actionEl) return;
      const id = actionEl.getAttribute("data-id");
      if (!id) return;
      state.selectedFormOrganizerId = id;
      void (async () => {
        try {
          await loadFormOrganizerDetail(id);
          if (el.formOrganizersBody) {
            el.formOrganizersBody.querySelectorAll("tr").forEach((row) => row.classList.remove("is-selected"));
            actionEl.closest("tr")?.classList.add("is-selected");
          }
        } catch (err) {
          toast(err?.message || "Failed to load organizer", "error");
        }
      })();
    });
    el.saveFormOrganizerReviewBtn?.addEventListener("click", () => {
      void submitFormOrganizerReview("", {
        action: "organizer_review_saved",
        confirm: true,
        title: "Save organizer review",
        confirmBody: "Save the risk, payout, and verification notes for this organizer?",
        confirmLabel: "Save review",
      });
    });
    el.approveFormOrganizerBtn?.addEventListener("click", () => {
      void submitFormOrganizerReview("APPROVED", {
        action: "organizer_approved",
        payoutStatus: "READY",
        prompt: true,
        required: true,
        title: "Approve organizer",
        body: "Add the verification note that explains why this organizer is approved.",
        label: "Verification note",
        okLabel: "Approve",
        confirm: true,
        confirmBody: "Approve this organizer and mark payouts ready?",
        confirmLabel: "Approve organizer",
      });
    });
    el.pauseFormOrganizerBtn?.addEventListener("click", () => {
      void submitFormOrganizerReview("PAUSED", {
        action: "organizer_paused",
        payoutStatus: "PAUSED",
        prompt: true,
        required: true,
        title: "Pause organizer",
        body: "What must be fixed before this organizer can receive payments?",
        label: "Required control",
        okLabel: "Pause",
        okVariant: "danger",
        confirm: true,
        confirmBody: "Pause this organizer and hold payouts?",
        confirmLabel: "Pause organizer",
      });
    });
    el.rejectFormOrganizerBtn?.addEventListener("click", () => {
      void submitFormOrganizerReview("REJECTED", {
        action: "organizer_rejected",
        payoutStatus: "REJECTED",
        prompt: true,
        required: true,
        title: "Reject organizer",
        body: "Add the rejection reason for the audit trail.",
        label: "Rejection reason",
        okLabel: "Reject",
        okVariant: "danger",
        confirm: true,
        confirmBody: "Reject this organizer request?",
        confirmLabel: "Reject organizer",
      });
    });

    el.churchesBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-action][data-id]");
      if (!actionEl) return;
      const action = actionEl.getAttribute("data-action");
      const id = actionEl.getAttribute("data-id");
      if (!id) return;

      if (action === "view") {
        state.selectedChurchId = id;
        void (async () => {
          try {
            await loadChurchDetail(id);
            openChurchDetailDialog();
          } catch (err) {
            toast(err?.message || "Failed to open church details", "error");
          }
        })();
        return;
      }

      if (action === "edit") {
        const church = selectedChurchById(id);
        openChurchDialog(church);
        return;
      }

      if (action === "toggle") {
        const active = actionEl.getAttribute("data-active") === "1";
        void toggleChurchStatus(id, active);
        return;
      }

      if (action === "activate-growth") {
        const church = selectedChurchById(id);
        void startChurchGrowthTrial(id, {
          title: "Activate Growth",
          body:
            `Start a 30-day Growth trial${church?.name ? ` for "${church.name}"` : ""}?\n\n` +
            "This will activate Growth access immediately.",
          okLabel: "Activate Growth",
          okVariant: "primary",
          successMessage: "Growth trial activated",
        });
        return;
      }

      if (action === "delete") {
        void deleteChurch(id);
      }
    });

    el.bookingsBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-action][data-id]");
      if (!actionEl) return;
      const action = actionEl.getAttribute("data-action");
      const id = actionEl.getAttribute("data-id");
      if (!id) return;
      if (action === "booking-confirm") {
        void updateBookingStatus(id, "CONFIRMED");
        return;
      }
      if (action === "booking-cancel") {
        void updateBookingStatus(id, "CANCELED");
      }
    });

    el.saveChurchAccountantAccessBtn?.addEventListener("click", () => {
      const churchId = String(state.selectedChurchId || "").trim();
      if (!churchId) {
        toast("Select a church first", "error");
        return;
      }

      const accountantTabs = readChurchAccountantTabsFromUi();
      if (!accountantTabs.length) {
        toast("Select at least one tab", "error");
        return;
      }

      void (async () => {
        try {
          await apiRequest(`/api/super/churches/${encodeURIComponent(churchId)}/admin-portal-settings`, {
            method: "PATCH",
            body: { accountantTabs },
          });
          toast("Accountant access saved", "success");
          await loadChurchDetail(churchId);
        } catch (err) {
          toast(err?.message || "Failed to save access", "error");
        }
      })();
    });

    el.inviteChurchAdminBtn?.addEventListener("click", () => {
      const churchId = String(state.selectedChurchId || "").trim();
      if (!churchId) {
        toast("Select a church first", "error");
        return;
      }
      // Reset form
      if (el.adminInviteFullName) el.adminInviteFullName.value = "";
      if (el.adminInvitePhone) el.adminInvitePhone.value = "";
      if (el.adminInviteEmail) el.adminInviteEmail.value = "";
      if (el.adminInviteResult) { el.adminInviteResult.classList.remove("visible"); el.adminInviteResult.textContent = ""; }
      if (el.adminInviteSaveBtn) { el.adminInviteSaveBtn.disabled = false; el.adminInviteSaveBtn.textContent = "Send invite"; }
      if (el.adminInviteDialog && typeof el.adminInviteDialog.showModal === "function") {
        el.adminInviteDialog.showModal();
        window.setTimeout(() => el.adminInviteFullName?.focus(), 20);
      }
    });

    el.adminInviteDialogForm?.addEventListener("submit", (event) => {
      event.preventDefault();
      const submitter = event.submitter;
      if (!submitter || submitter.value !== "ok") {
        el.adminInviteDialog?.close("cancel");
        return;
      }
      const churchId = String(state.selectedChurchId || "").trim();
      if (!churchId) { toast("No church selected", "error"); return; }
      const fullName = String(el.adminInviteFullName?.value || "").trim();
      const phone = String(el.adminInvitePhone?.value || "").trim();
      const email = String(el.adminInviteEmail?.value || "").trim();
      if (!fullName) { toast("Full name is required", "error"); return; }
      if (!phone && !email) { toast("Phone or email is required", "error"); return; }

      el.adminInviteSaveBtn.disabled = true;
      el.adminInviteSaveBtn.textContent = "Inviting…";

      void (async () => {
        try {
          const result = await apiRequest(
            `/api/super/churches/${encodeURIComponent(churchId)}/admins/invite`,
            { method: "POST", body: { fullName, phone: phone || undefined, email: email || undefined } }
          );
          const tempPwd = result?.invite?.temporaryPassword;
          if (el.adminInviteResult) {
            const strong = document.createElement("strong");
            strong.textContent = "Admin invited.";
            const code = document.createElement("code");
            code.textContent = tempPwd || "-";
            const tail = document.createTextNode(" Share this with the admin to complete setup.");
            el.adminInviteResult.replaceChildren(
              strong,
              document.createTextNode(" Temporary password: "),
              code,
              document.createElement("br"),
              tail
            );
            el.adminInviteResult.classList.add("visible");
          }
          if (el.adminInviteSaveBtn) { el.adminInviteSaveBtn.disabled = true; el.adminInviteSaveBtn.textContent = "Invited ✓"; }
          toast("Admin invited successfully", "success");
          await loadChurchDetail(churchId);
        } catch (err) {
          if (el.adminInviteSaveBtn) { el.adminInviteSaveBtn.disabled = false; el.adminInviteSaveBtn.textContent = "Send invite"; }
          toast(err?.message || "Failed to invite admin", "error");
        }
      })();
    });

    el.startChurchGrowthTrialBtn?.addEventListener("click", () => {
      const churchId = String(state.selectedChurchId || "").trim();
      const church = selectedChurchById(churchId);
      void startChurchGrowthTrial(churchId, {
        title: "Start 30-day trial",
        body:
          `Start a 30-day Growth trial${church?.name ? ` for "${church.name}"` : ""}?\n\n` +
          "This will activate Growth access immediately.",
        okLabel: "Start trial",
        okVariant: "primary",
        successMessage: "30-day Growth trial started",
      });
    });

    el.grantChurchAnchorTrialBtn?.addEventListener("click", () => {
      const churchId = String(state.selectedChurchId || "").trim();
      const church = selectedChurchById(churchId);
      void startChurchGrowthTrial(churchId, {
        title: "Grant six-month Anchor trial",
        body:
          `Grant full Growth access free for six calendar months${church?.name ? ` to "${church.name}"` : ""}?\n\n` +
          "This starts or resets the church trial immediately and records the Anchor entitlement in the subscription audit.",
        okLabel: "Grant 6 months free",
        okVariant: "primary",
        successMessage: "Six-month Anchor trial granted",
        requestBody: { grantAnchorChurchTrial: true },
      });
    });

    el.grantChurchPlusDiscountBtn?.addEventListener("click", () => {
      const churchId = String(state.selectedChurchId || "").trim();
      const church = selectedChurchById(churchId);
      void grantChurchPlusDiscount(churchId, {
        title: "Grant Church+ R499 discount",
        body:
          `Grant Church+ at R499/month for 6 months${church?.name ? ` to "${church.name}"` : ""}?\n\n` +
          "This is for launch/support discounts and will apply only to this church subscription.",
        okLabel: "Grant discount",
        okVariant: "primary",
        successMessage: "Church+ R499 discount saved",
      });
    });

    el.markChurchGrowthPastDueBtn?.addEventListener("click", () => {
      const churchId = String(state.selectedChurchId || "").trim();
      const church = selectedChurchById(churchId);
      void updateChurchGrowthStatus(churchId, "GRACE", {
        title: "Start 30-day grace",
        body:
          `Start a 30-day Growth grace window${church?.name ? ` for "${church.name}"` : ""}?\n\n` +
          "The church keeps access during grace while billing is being resolved.",
        okLabel: "Start grace",
        okVariant: "primary",
        successMessage: "30-day grace started",
      });
    });

    el.cancelChurchGrowthBtn?.addEventListener("click", () => {
      const churchId = String(state.selectedChurchId || "").trim();
      const church = selectedChurchById(churchId);
      void updateChurchGrowthStatus(churchId, "CANCELLED", {
        title: "Cancel Growth access",
        body:
          `Cancel Growth access${church?.name ? ` for "${church.name}"` : ""}?\n\n` +
          "This removes Growth access until the subscription is restored.",
        okLabel: "Cancel Growth",
        okVariant: "danger",
        successMessage: "Growth access cancelled",
      });
    });

    el.churchDialogForm?.addEventListener("submit", (event) => {
      event.preventDefault();
      const submitter = event.submitter;
      if (!submitter || submitter.value !== "ok") {
        el.churchDialog?.close("cancel");
        return;
      }
      void saveChurchFromDialog();
    });
    el.churchDialogLogoUrl?.addEventListener("input", () => {
      renderChurchDialogLogoPreview(el.churchDialogLogoUrl.value || "");
    });
    el.churchDialogPlatformFeeTier?.addEventListener("change", () => {
      syncChurchDialogTierFeatureLocks();
    });
    el.churchDialogLogoFile?.addEventListener("change", (event) => {
      const file = event.target?.files?.[0];
      if (!file) return;
      void imageFileToDataUrl(file, { label: "Logo", maxBytes: 768 * 1024 })
        .then((dataUrl) => {
          if (el.churchDialogLogoUrl) el.churchDialogLogoUrl.value = dataUrl;
          renderChurchDialogLogoPreview(dataUrl);
          toast("Logo ready to save", "success");
        })
        .catch((err) => {
          if (el.churchDialogLogoFile) el.churchDialogLogoFile.value = "";
          toast(err?.message || "Could not read logo", "error");
        });
    });

    el.editChurchBankAccountsBtn?.addEventListener("click", () => {
      openChurchBankDialog();
    });
    el.editChurchDetailsBtn?.addEventListener("click", () => {
      if (!state.selectedChurchId) {
        toast("Select a church first", "error");
        return;
      }
      const church = state.selectedChurchDetail?.church || selectedChurchById(state.selectedChurchId);
      if (!church) {
        toast("Church details are still loading. Try again.", "error");
        return;
      }
      if (el.churchDetailDialog?.open) {
        el.churchDetailDialog.close("edit");
      }
      openChurchDialog(church);
    });
    el.connectChurchPaystackBtn?.addEventListener("click", () => {
      void connectSelectedChurchPaystack();
    });
    el.pauseChurchSettlementBtn?.addEventListener("click", () => {
      void pauseSelectedChurchSettlement();
    });
    el.pauseNoticeChurchBtn?.addEventListener("click", () => {
      void emailSelectedChurchPauseNotice();
    });
    el.reviewChurchBankAccountsBtn?.addEventListener("click", () => {
      openChurchBankDialog();
    });
    el.churchBankAccountsBody?.addEventListener("click", (event) => {
      const btn = event.target?.closest?.("[data-bank-action='verify-saved']");
      if (!btn) return;
      void verifySelectedChurchBankAccount(btn.dataset.id || "");
    });

    el.churchBankDialogForm?.addEventListener("submit", (event) => {
      event.preventDefault();
      const submitter = event.submitter;
      if (!submitter || submitter.value !== "ok") {
        el.churchBankDialog?.close("cancel");
        return;
      }
      void (async () => {
        try {
          await saveChurchBankAccountsFromDialog();
          el.churchBankDialog?.close("ok");
        } catch (err) {
          toast(err?.message || "Failed to save bank accounts", "error");
        }
      })();
    });

    el.churchBankAddAccountBtn?.addEventListener("click", () => {
      if (!Array.isArray(state.churchBankAccountsDraft)) state.churchBankAccountsDraft = [];
      if (state.churchBankAccountsDraft.length >= 5) {
        toast("Maximum of 5 bank accounts", "error");
        return;
      }
      state.churchBankAccountsDraft.push(blankBankAccount(false));
      state.churchBankAccountsDraft = ensurePrimaryAccount(state.churchBankAccountsDraft);
      renderBankAccountsEditor(el.churchBankAccountsList, state.churchBankAccountsDraft, {
        primaryGroup: "churchBankPrimary",
      });
    });

    el.churchBankAccountsList?.addEventListener("input", (event) => {
      const target = event.target;
      if (!(target instanceof HTMLElement)) return;
      const field = target.getAttribute("data-bank-field");
      const indexRaw = target.getAttribute("data-bank-index");
      if (!field || indexRaw == null) return;
      const idx = Number(indexRaw);
      if (!Number.isFinite(idx) || idx < 0) return;
      if (!Array.isArray(state.churchBankAccountsDraft) || !state.churchBankAccountsDraft[idx]) return;
      const value = String(target.value || "");
      state.churchBankAccountsDraft[idx] = { ...state.churchBankAccountsDraft[idx], [field]: value };
    });

    el.churchBankAccountsList?.addEventListener("change", (event) => {
      const target = event.target;
      if (!(target instanceof HTMLElement)) return;
      if (target.getAttribute("data-bank-action") !== "bank-select") return;
      applySelectedBankToAccountList(state.churchBankAccountsDraft, target);
      renderBankAccountsEditor(el.churchBankAccountsList, state.churchBankAccountsDraft, {
        primaryGroup: "churchBankPrimary",
      });
    });

    el.churchBankAccountsList?.addEventListener("click", (event) => {
      const removeBtn = event.target.closest("button[data-bank-action='remove'][data-bank-index]");
      if (removeBtn) {
        const idx = Number(removeBtn.getAttribute("data-bank-index"));
        if (!Number.isFinite(idx) || idx < 0) return;
        if (!Array.isArray(state.churchBankAccountsDraft)) return;
        state.churchBankAccountsDraft.splice(idx, 1);
        if (!state.churchBankAccountsDraft.length) state.churchBankAccountsDraft = [blankBankAccount(true)];
        state.churchBankAccountsDraft = ensurePrimaryAccount(state.churchBankAccountsDraft);
        renderBankAccountsEditor(el.churchBankAccountsList, state.churchBankAccountsDraft, {
          primaryGroup: "churchBankPrimary",
        });
        return;
      }

      const primaryRadio = event.target.closest("input[data-bank-action='primary'][data-bank-index]");
      if (primaryRadio) {
        const idx = Number(primaryRadio.getAttribute("data-bank-index"));
        if (!Number.isFinite(idx) || idx < 0) return;
        if (!Array.isArray(state.churchBankAccountsDraft)) return;
        state.churchBankAccountsDraft = state.churchBankAccountsDraft.map((row, rowIdx) => ({
          ...row,
          isPrimary: rowIdx === idx,
        }));
        renderBankAccountsEditor(el.churchBankAccountsList, state.churchBankAccountsDraft, {
          primaryGroup: "churchBankPrimary",
        });
      }
    });

    el.applyOnboardingFiltersBtn?.addEventListener("click", () => {
      void loadOnboardingRequests();
    });

    el.onboardingBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-onboarding-action][data-id]");
      if (!actionEl) return;
      const requestId = actionEl.getAttribute("data-id");
      const action = actionEl.getAttribute("data-onboarding-action");
      if (!requestId || !action) return;

      if (action === "view") {
        void loadAndOpenOnboardingDetail(requestId).catch((err) => toast(err?.message || "Could not load onboarding request", "error"));
        return;
      }
      if (action === "cipc") {
        void previewOnboardingDocument(requestId, "cipc").catch((err) => toast(err?.message || "Could not preview CIPC document", "error"));
        return;
      }
      if (action === "representative-id") {
        void previewOnboardingDocument(requestId, "representative-id").catch((err) => toast(err?.message || "Could not preview representative ID", "error"));
        return;
      }
      if (action === "proof-of-address") {
        void previewOnboardingDocument(requestId, "proof-of-address").catch((err) => toast(err?.message || "Could not preview proof of address", "error"));
        return;
      }
      if (action === "representative-authorization") {
        void previewOnboardingDocument(requestId, "representative-authorization").catch((err) => toast(err?.message || "Could not preview authorization document", "error"));
        return;
      }
      if (action === "bank") {
        void previewOnboardingDocument(requestId, "bank").catch((err) => toast(err?.message || "Could not preview bank document", "error"));
        return;
      }
      if (action === "delete") {
        void deleteOnboardingRequest(requestId);
      }
    });

    el.onboardingDownloadCipcBtn?.addEventListener("click", () => {
      void previewOnboardingDocument(state.selectedOnboardingId, "cipc").catch((err) => toast(err?.message || "Could not preview CIPC document", "error"));
    });

    el.onboardingDownloadRepresentativeIdBtn?.addEventListener("click", () => {
      void previewOnboardingDocument(state.selectedOnboardingId, "representative-id").catch((err) => toast(err?.message || "Could not preview representative ID", "error"));
    });

    el.onboardingDownloadProofOfAddressBtn?.addEventListener("click", () => {
      void previewOnboardingDocument(state.selectedOnboardingId, "proof-of-address").catch((err) => toast(err?.message || "Could not preview proof of address", "error"));
    });

    el.onboardingDownloadRepresentativeAuthorizationBtn?.addEventListener("click", () => {
      void previewOnboardingDocument(state.selectedOnboardingId, "representative-authorization").catch((err) => toast(err?.message || "Could not preview authorization document", "error"));
    });

    el.onboardingDownloadBankBtn?.addEventListener("click", () => {
      void previewOnboardingDocument(state.selectedOnboardingId, "bank").catch((err) => toast(err?.message || "Could not preview bank document", "error"));
    });

    el.onboardingEditBtn?.addEventListener("click", () => {
      if (el.onboardingDetailDialog?.open) el.onboardingDetailDialog.close("edit");
      openOnboardingEditDialog();
    });

    el.onboardingReplaceCipcBtn?.addEventListener("click", () => {
      void replaceOnboardingDocumentFromPicker("cipc");
    });

    el.onboardingReplaceRepresentativeIdBtn?.addEventListener("click", () => {
      void replaceOnboardingDocumentFromPicker("representative-id");
    });

    el.onboardingReplaceProofOfAddressBtn?.addEventListener("click", () => {
      void replaceOnboardingDocumentFromPicker("proof-of-address");
    });

    el.onboardingReplaceRepresentativeAuthorizationBtn?.addEventListener("click", () => {
      void replaceOnboardingDocumentFromPicker("representative-authorization");
    });

    el.onboardingReplaceBankBtn?.addEventListener("click", () => {
      void replaceOnboardingDocumentFromPicker("bank");
    });

    el.onboardingConfirmBankProofBtn?.addEventListener("click", () => {
      void confirmOnboardingBankProofFreshness(state.selectedOnboardingId);
    });

    el.onboardingEditDialogForm?.addEventListener("submit", (event) => {
      event.preventDefault();
      const submitter = event.submitter;
      if (!submitter || submitter.value !== "ok") {
        el.onboardingEditDialog?.close("cancel");
        return;
      }
      void (async () => {
        try {
          await saveOnboardingEditsFromDialog();
          el.onboardingEditDialog?.close("ok");
        } catch (err) {
          toast(err?.message || "Failed to save onboarding changes", "error");
        }
      })();
    });

    el.onboardingAddBankAccountBtn?.addEventListener("click", () => {
      if (!state.onboardingEditDraft) state.onboardingEditDraft = { requestId: "", bankAccounts: [] };
      if (!Array.isArray(state.onboardingEditDraft.bankAccounts)) state.onboardingEditDraft.bankAccounts = [];
      if (state.onboardingEditDraft.bankAccounts.length >= 5) {
        toast("Maximum of 5 bank accounts", "error");
        return;
      }
      state.onboardingEditDraft.bankAccounts.push(blankBankAccount(false));
      state.onboardingEditDraft.bankAccounts = ensurePrimaryAccount(state.onboardingEditDraft.bankAccounts);
      renderBankAccountsEditor(el.onboardingBankAccountsList, state.onboardingEditDraft.bankAccounts, {
        primaryGroup: "onboardingBankPrimary",
        verifySaved: true,
      });
    });

    el.onboardingBankAccountsList?.addEventListener("input", (event) => {
      const target = event.target;
      if (!(target instanceof HTMLElement)) return;
      const field = target.getAttribute("data-bank-field");
      const indexRaw = target.getAttribute("data-bank-index");
      if (!field || indexRaw == null) return;
      const idx = Number(indexRaw);
      if (!Number.isFinite(idx) || idx < 0) return;
      if (!state.onboardingEditDraft || !Array.isArray(state.onboardingEditDraft.bankAccounts)) return;
      if (!state.onboardingEditDraft.bankAccounts[idx]) return;
      const value = String(target.value || "");
      state.onboardingEditDraft.bankAccounts[idx] = { ...state.onboardingEditDraft.bankAccounts[idx], [field]: value };
    });

    el.onboardingBankAccountsList?.addEventListener("change", (event) => {
      const target = event.target;
      if (!(target instanceof HTMLElement)) return;
      if (target.getAttribute("data-bank-action") !== "bank-select") return;
      if (!state.onboardingEditDraft || !Array.isArray(state.onboardingEditDraft.bankAccounts)) return;
      applySelectedBankToAccountList(state.onboardingEditDraft.bankAccounts, target);
      renderBankAccountsEditor(el.onboardingBankAccountsList, state.onboardingEditDraft.bankAccounts, {
        primaryGroup: "onboardingBankPrimary",
        verifySaved: true,
      });
    });

    el.onboardingBankAccountsList?.addEventListener("click", (event) => {
      const verifyBtn = event.target.closest("button[data-bank-action='verify-saved-editor'][data-bank-id]");
      if (verifyBtn) {
        void verifySelectedOnboardingBankAccount(verifyBtn.getAttribute("data-bank-id") || "");
        return;
      }

      const removeBtn = event.target.closest("button[data-bank-action='remove'][data-bank-index]");
      if (removeBtn) {
        const idx = Number(removeBtn.getAttribute("data-bank-index"));
        if (!Number.isFinite(idx) || idx < 0) return;
        if (!state.onboardingEditDraft || !Array.isArray(state.onboardingEditDraft.bankAccounts)) return;
        state.onboardingEditDraft.bankAccounts.splice(idx, 1);
        if (!state.onboardingEditDraft.bankAccounts.length) state.onboardingEditDraft.bankAccounts = [blankBankAccount(true)];
        state.onboardingEditDraft.bankAccounts = ensurePrimaryAccount(state.onboardingEditDraft.bankAccounts);
        renderBankAccountsEditor(el.onboardingBankAccountsList, state.onboardingEditDraft.bankAccounts, {
          primaryGroup: "onboardingBankPrimary",
          verifySaved: true,
        });
        return;
      }

      const primaryRadio = event.target.closest("input[data-bank-action='primary'][data-bank-index]");
      if (primaryRadio) {
        const idx = Number(primaryRadio.getAttribute("data-bank-index"));
        if (!Number.isFinite(idx) || idx < 0) return;
        if (!state.onboardingEditDraft || !Array.isArray(state.onboardingEditDraft.bankAccounts)) return;
        state.onboardingEditDraft.bankAccounts = state.onboardingEditDraft.bankAccounts.map((row, rowIdx) => ({
          ...row,
          isPrimary: rowIdx === idx,
        }));
        renderBankAccountsEditor(el.onboardingBankAccountsList, state.onboardingEditDraft.bankAccounts, {
          primaryGroup: "onboardingBankPrimary",
          verifySaved: true,
        });
      }
    });

    el.onboardingApproveBtn?.addEventListener("click", () => {
      void approveOnboardingRequest(state.selectedOnboardingId);
    });

    el.onboardingRejectBtn?.addEventListener("click", () => {
      void rejectOnboardingRequest(state.selectedOnboardingId);
    });

    el.onboardingPauseChurchBtn?.addEventListener("click", () => {
      void pauseApprovedOnboardingChurch(state.selectedOnboardingId);
    });

    el.onboardingDeleteBtn?.addEventListener("click", () => {
      void deleteOnboardingRequest(state.selectedOnboardingId);
    });

    el.openCreateJobBtn?.addEventListener("click", () => {
      resetJobForm();
      el.jobTitleInput?.focus();
    });

    el.applyJobsFiltersBtn?.addEventListener("click", () => {
      void loadJobs();
    });

    el.jobsBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-job-action][data-id]");
      if (!actionEl) return;
      const action = actionEl.getAttribute("data-job-action");
      const id = actionEl.getAttribute("data-id");
      if (!action || !id) return;

      if (action === "preview") {
        void previewJob(id);
        return;
      }

      if (action === "edit") {
        const job = selectedJobById(id);
        if (!job) {
          toast("Job advert not found", "error");
          return;
        }
        fillJobForm(job);
        return;
      }

      if (action === "status") {
        const nextStatus = actionEl.getAttribute("data-next-status");
        void updateJobStatus(id, nextStatus);
        return;
      }

      if (action === "copyLink") {
        const job = selectedAnyJobById(id);
        const url = jobPublicUrl(job);
        if (!url) {
          toast("This job does not have a public link yet.", "error");
          return;
        }
        void showMessageAction({
          title: "Public job link",
          body: "This job is published and can be shared.",
          detail: url,
          okLabel: "Done",
          copyValue: url,
        });
        return;
      }

      if (action === "delete") {
        void deleteJobAdvert(id);
      }
    });

    el.companyJobsBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-job-action][data-id]");
      if (!actionEl) return;
      const action = actionEl.getAttribute("data-job-action");
      const id = actionEl.getAttribute("data-id");
      if (!action || !id) return;

      if (action === "preview") {
        void previewJob(id);
        return;
      }

      if (action === "edit") {
        const job = selectedJobById(id);
        if (!job) {
          toast("ChurPay job advert not found", "error");
          return;
        }
        fillJobForm(job);
        return;
      }

      if (action === "status") {
        const nextStatus = actionEl.getAttribute("data-next-status");
        void updateJobStatus(id, nextStatus);
        return;
      }

      if (action === "copyLink") {
        const job = selectedJobById(id);
        const url = jobPublicUrl(job);
        if (!url) {
          toast("This job does not have a public link yet.", "error");
          return;
        }
        void showMessageAction({
          title: "Public job link",
          body: "This job is published and can be shared.",
          detail: url,
          okLabel: "Done",
          copyValue: url,
        });
        return;
      }

      if (action === "delete") {
        void deleteJobAdvert(id);
      }
    });

    el.jobForm?.addEventListener("submit", (event) => {
      event.preventDefault();
      void (async () => {
        try {
          await saveJobFromForm();
        } catch (err) {
          console.error("[super/jobs] save error", err?.message || err, err?.stack);
          setJobFormMeta(err?.message || "Could not save job advert.", "error");
          toast(err?.message || "Could not save job advert", "error");
        }
      })();
    });

    el.resetJobFormBtn?.addEventListener("click", () => {
      resetJobForm();
    });

    el.deleteJobBtn?.addEventListener("click", () => {
      if (!state.selectedJobId) {
        toast("Select a job advert first", "error");
        return;
      }
      void deleteJobAdvert(state.selectedJobId);
    });

    el.applyTxFiltersBtn?.addEventListener("click", () => {
      void loadTransactions();
    });

    el.exportTxBtn?.addEventListener("click", () => {
      void exportTransactions();
    });

    el.applyFundFiltersBtn?.addEventListener("click", () => {
      void loadFunds();
    });

    el.fundsBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-fund-action][data-id]");
      if (!actionEl) return;
      const action = actionEl.getAttribute("data-fund-action");
      const id = actionEl.getAttribute("data-id");
      if (!id) return;

      if (action === "qr") {
        void openFundQr(id);
        return;
      }

      if (action === "edit") {
        void editFund(id);
        return;
      }

      if (action === "toggle") {
        const active = actionEl.getAttribute("data-active") === "1";
        void toggleFund(id, active);
      }
    });

    el.copyQrPayloadBtn?.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(el.qrPayload.value || "");
        toast("QR payload copied", "success");
      } catch (_err) {
        toast("Unable to copy payload", "error");
      }
    });

    el.copyQrWebBtn?.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(el.qrWebLink.value || "");
        toast("Web link copied", "success");
      } catch (_err) {
        toast("Unable to copy web link", "error");
      }
    });

    el.documentPreviewDialog?.addEventListener("close", () => {
      closeDocumentPreviewDialog();
    });

    el.memberEditClearChurchBtn?.addEventListener("click", () => {
      if (el.memberEditClearChurchBtn.disabled) return;
      if (el.memberEditChurchJoinCode) {
        el.memberEditChurchJoinCode.value = "NONE";
        el.memberEditChurchJoinCode.focus();
        el.memberEditChurchJoinCode.select();
      }
    });

    el.memberEditDialogForm?.addEventListener("submit", (event) => {
      event.preventDefault();
      const submitter = event.submitter;
      if (!submitter || submitter.value !== "ok") {
        el.memberEditDialog?.close("cancel");
        return;
      }
      void saveMemberDetailsFromDialog();
    });

    el.memberEditDialog?.addEventListener("close", () => {
      resetMemberEditDialogState();
    });

    el.memberActionsEditBtn?.addEventListener("click", () => {
      const member = memberById(state.memberActionsMemberId);
      if (!member) {
        toast("Member not found in current list. Refresh and try again.", "error");
        return;
      }
      el.memberActionsDialog?.close("edit");
      openMemberEditDialog(member);
    });

    el.memberActionsRoleBtn?.addEventListener("click", () => {
      const member = memberById(state.memberActionsMemberId);
      if (!member) {
        toast("Member not found in current list. Refresh and try again.", "error");
        return;
      }
      el.memberActionsDialog?.close("role");
      openMemberRoleDialog(member);
    });

    el.memberActionsDobBtn?.addEventListener("click", () => {
      const member = memberById(state.memberActionsMemberId);
      if (!member) {
        toast("Member not found in current list. Refresh and try again.", "error");
        return;
      }
      el.memberActionsDialog?.close("dob");
      openMemberDateOfBirthDialog(member);
    });

    el.memberActionsResetBtn?.addEventListener("click", () => {
      const member = memberById(state.memberActionsMemberId);
      if (!member) {
        toast("Member not found in current list. Refresh and try again.", "error");
        return;
      }
      el.memberActionsDialog?.close("reset");
      void requestMemberPasswordReset(member.id);
    });

    el.memberActionsDeleteBtn?.addEventListener("click", () => {
      const member = memberById(state.memberActionsMemberId);
      if (!member) {
        toast("Member not found in current list. Refresh and try again.", "error");
        return;
      }
      el.memberActionsDialog?.close("delete");
      void deleteInactiveMember(member);
    });

    el.memberActionsDialog?.addEventListener("close", () => {
      clearMemberActionsDialogState();
    });

    el.memberRoleDialogForm?.addEventListener("submit", (event) => {
      event.preventDefault();
      const submitter = event.submitter;
      if (!submitter || submitter.value !== "ok") {
        el.memberRoleDialog?.close("cancel");
        return;
      }

      void (async () => {
        const memberId = String(state.memberActionsMemberId || "").trim();
        const role = String(el.memberRoleDialogSelect?.value || "").trim().toLowerCase();
        if (!memberId) {
          toast("No member selected.", "error");
          return;
        }
        if (el.memberRoleDialogSaveBtn) {
          el.memberRoleDialogSaveBtn.disabled = true;
          el.memberRoleDialogSaveBtn.textContent = "Saving...";
        }
        try {
          await saveMemberRole(memberId, role);
          el.memberRoleDialog?.close("ok");
        } catch (err) {
          toast(err?.message || "Failed to update role", "error");
        } finally {
          if (el.memberRoleDialogSaveBtn) {
            el.memberRoleDialogSaveBtn.disabled = false;
            el.memberRoleDialogSaveBtn.textContent = "Save role";
          }
        }
      })();
    });

    el.memberDobDialogClearBtn?.addEventListener("click", () => {
      if (el.memberDobDialogInput) el.memberDobDialogInput.value = "";
    });

    el.memberDobDialogForm?.addEventListener("submit", (event) => {
      event.preventDefault();
      const submitter = event.submitter;
      if (!submitter || submitter.value !== "ok") {
        el.memberDobDialog?.close("cancel");
        return;
      }

      void (async () => {
        const memberId = String(state.memberActionsMemberId || "").trim();
        const dobValue = String(el.memberDobDialogInput?.value || "").trim();
        if (!memberId) {
          toast("No member selected.", "error");
          return;
        }
        if (el.memberDobDialogSaveBtn) {
          el.memberDobDialogSaveBtn.disabled = true;
          el.memberDobDialogSaveBtn.textContent = "Saving...";
        }
        try {
          await saveMemberDateOfBirth(memberId, dobValue);
          el.memberDobDialog?.close("ok");
        } catch (err) {
          toast(err?.message || "Failed to update date of birth", "error");
        } finally {
          if (el.memberDobDialogSaveBtn) {
            el.memberDobDialogSaveBtn.disabled = false;
            el.memberDobDialogSaveBtn.textContent = "Save DOB";
          }
        }
      })();
    });

    el.applyMemberFiltersBtn?.addEventListener("click", () => {
      void loadMembers();
    });

    el.membersBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-member-action]");
      if (!actionEl) return;
      const action = actionEl.getAttribute("data-member-action");
      const id = actionEl.getAttribute("data-id");
      const member = memberById(id);
      if (!member) {
        toast("Member not found in current list. Refresh and try again.", "error");
        return;
      }
      if (action === "manage") {
        openMemberActionsDialog(member);
        return;
      }
      if (action === "edit") {
        openMemberEditDialog(member);
        return;
      }
      if (action === "role") {
        openMemberRoleDialog(member);
        return;
      }
      if (action === "dob") {
        openMemberDateOfBirthDialog(member);
        return;
      }
      if (action === "reset") {
        void requestMemberPasswordReset(id);
        return;
      }
      if (action === "delete") {
        void deleteInactiveMember(member);
      }
    });

    el.legalDocsBody?.addEventListener("click", (event) => {
      const actionEl = event.target.closest("button[data-legal-action][data-key]");
      if (!actionEl) return;
      const action = actionEl.getAttribute("data-legal-action");
      const key = actionEl.getAttribute("data-key");
      if (action === "edit") {
        void (async () => {
          try {
            await openLegalDocDialog(key);
          } catch (err) {
            toast(err?.message || "Failed to load document", "error");
          }
        })();
      }
    });

    el.legalDocDialogForm?.addEventListener("submit", (event) => {
      event.preventDefault();
      const submitter = event.submitter;
      if (!submitter || submitter.value !== "ok") {
        el.legalDocDialog?.close("cancel");
        return;
      }
      void (async () => {
        try {
          await saveLegalDocFromDialog();
        } catch (err) {
          toast(err?.message || "Failed to save document", "error");
        }
      })();
    });

    window.addEventListener("popstate", () => {
      const parsed = pathToTab(window.location.pathname);
      state.selectedChurchId = parsed.churchId || "";
      activateTab(parsed.tab, false);
    });
  }

  async function init() {
    showLoading(true);
    installLogoFallback();
    applyTheme(window.localStorage.getItem(THEME_KEY) || "system");
    startSystemThemeSync();
    bindEvents();

    const authed = await ensureAuth();
    if (!authed) return;

    el.appView.classList.remove("hidden");
    restoreSidebarCollapsed();

    try {
      const parsed = pathToTab(window.location.pathname);
      state.selectedChurchId = parsed.churchId || "";
      activateTab(parsed.tab, false);
      showInlineStatus("");
      window.setTimeout(() => {
        Promise.all([
          state.churches.length ? Promise.resolve() : loadChurchOptions(),
          state.funds.length ? Promise.resolve() : loadFundsOptions(),
          refreshOnboardingPendingBadge(),
        ]).catch((err) => {
          console.warn("[super/init] deferred portal data failed", err?.message || err);
        });
      }, 80);
    } catch (err) {
      console.error("[super/init] error", err?.message || err, err?.stack);
      showInlineStatus(err?.message || "Failed to initialize super portal", "error");
    } finally {
      showLoading(false);
    }
  }

  init();
})();
