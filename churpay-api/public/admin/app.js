(function () {
  "use strict";

  const TOKEN_KEY = "churpay.admin.token";
  const THEME_KEY = "churpay.admin.theme.vessel";
  const LAST_ACTIVITY_KEY = "churpay.admin.lastActivityAt";
  const INACTIVITY_TIMEOUT_MS = 30 * 60 * 1000;
  const INACTIVITY_WARNING_BEFORE_MS = 60 * 1000;
  const ACTIVITY_EVENTS = ["pointerdown", "click", "keydown", "touchstart", "input", "wheel"];
  const SYSTEM_THEME_QUERY = "(prefers-color-scheme: dark)";
  const ADMIN_MEMBER_ROLE_OPTIONS = [
    ["admin", "Admin"],
    ["pastor", "Pastor"],
    ["member", "Member"],
    ["accountant", "Account"],
  ];

  const state = {
    token: "",
    profile: null,
    allowedTabs: [],
    portalSettings: { accountantTabs: [] },
    portalSettingsLoaded: false,
    adminUnreadNotificationCount: 0,
    adminNotifications: [],
    adminNotificationsMeta: { count: 0, returned: 0, limit: 20, offset: 0 },
    adminNotificationsUnavailable: false,
    adminWhatsAppConsent: createInitialAdminWhatsAppConsentState(),
    adminWhatsAppConsentUnavailable: false,
    adminPushTokens: [],
    adminPushTokenMeta: { activeTokenCount: 0 },
    settingsDeviceAccounts: [],
    settingsDeviceAccountsUnavailable: false,
    settingsDeviceAccountsError: "",
    church: null,
    funds: [],
    totals: [],
    totalsSummary: { allTimeTotal: 0, currentMonthTotal: 0 },
    dashboardTransactions: [],
    homeVisitorFollowupPreview: null,
    homePrayerRequests: null,
    homeOperationsOverview: null,
    homeServicesData: null,
    homeChildrenCheckins: null,
    homeAttendanceData: null,
    dashboardMemberCount: 0,
    chartDays: 14,
    financeWeeks: 12,
    financeDonorFilters: {
      search: "",
      source: "",
      limit: 12,
      offset: 0,
    },
    financeDonorRows: [],
    financeDonorMeta: { count: 0, returned: 0, limit: 12, offset: 0 },
    financeExpenseRows: [],
    financeExpenseMeta: { count: 0, returned: 0, limit: 8, offset: 0 },
    financeRecurringRows: [],
    financeRecurringMeta: { count: 0, returned: 0, limit: 12, offset: 0 },
    financeRecurringResult: null,
    financeGivingLinkResult: null,
    txRows: [],
    txMeta: { limit: 50, offset: 0, count: 0, returned: 0 },
    txFilters: {
      search: "",
      fundId: "",
      channel: "",
      status: "",
      from: "",
      to: "",
      limit: 50,
    },
    members: [],
    memberRecordCache: {},
    selectedMemberId: "",
    pendingMemberRecordOpen: false,
    memberMeta: { count: 0, returned: 0, limit: 50, offset: 0 },
    memberFilters: {
      search: "",
      role: "",
      limit: 50,
      sortBy: "createdAt",
      sortDirection: "desc",
    },
    currentTab: "dashboard",
    qr: null,
    sidebarOpen: false,
    statementFilters: {
      from: "",
      to: "",
      allStatuses: false,
    },
    authTwoFactor: null,
    payfastStatus: null,
    paystackStatus: null,
    growthSubscription: null,
    operationsView: "overview",
    communicationsEntry: "followups",
    operationsGroupId: "",
    operationsGroupRows: [],
    operationsFollowupRows: [],
    operationsFollowupSelectedId: "",
    operationsFollowupFilter: "OPEN",
    operationsFollowupPage: 1,
    operationsFollowupPinnedRecord: null,
    operationsFollowupLastClosedRecord: null,
    operationsFollowupsData: null,
    operationsAutoFollowupsPreview: null,
    operationsFollowupRecordCache: {},
    operationsAttendanceRows: [],
    operationsAttendanceSummary: null,
    operationsServiceRows: [],
    operationsEventRows: [],
    operationsBroadcastRows: [],
    operationsBroadcastAudienceRows: [],
    operationsBroadcastTemplateRows: [],
    operationsChildrenRows: [],
    operationsChildrenCheckInRows: [],
    operationsChildrenService: null,
    operationsChildrenFilters: {
      search: "",
      source: "ALL",
    },
    operationsChildrenHouseholdRouteMode: "unknown",
    operationsDesk: createInitialOperationsDeskState(),
    operationsChildrenEditor: createInitialOperationsChildrenEditorState(),
    operationsEventEditor: createInitialOperationsEventEditorState(),
  };

  const TAB_PATHS = {
    dashboard: "/admin/home",
    finance: "/admin/finance/giving-analytics",
    transactions: "/admin/finance",
    statements: "/admin/finance/statements",
    funds: "/admin/finance/funds",
    qr: "/admin/finance/qr",
    members: "/admin/people",
    operations: "/admin/church-life",
    communications: "/admin/comms",
    settings: "/admin/setup",
  };

  const TAB_TITLE = {
    dashboard: "Home",
    finance: "Finance",
    growth: "Growth",
    transactions: "Transactions",
    statements: "Statements",
    funds: "Funds",
    qr: "QR Codes",
    members: "People",
    operations: "Church Life",
    communications: "Comms",
    settings: "Setup",
  };
  const ENABLE_VOLUNTEERS_TIER = false;
  const ENABLE_GROUPS_TIER = false;

  const CHURCH_LIFE_VIEWS = [
    "overview",
    "attendance",
    "insights",
    "services",
    "followups",
    "prayer",
    "apologies",
    "events",
    "broadcasts",
    "children",
  ];
  if (ENABLE_GROUPS_TIER) CHURCH_LIFE_VIEWS.push("groups");
  if (ENABLE_VOLUNTEERS_TIER) CHURCH_LIFE_VIEWS.push("volunteers");
  const CHURCH_LIFE_VIEW_ALIASES = {
    schedules: ENABLE_VOLUNTEERS_TIER ? "volunteers" : "services",
    groups: ENABLE_GROUPS_TIER ? "groups" : "followups",
    crm: "followups",
    events: "events",
    attendance: "attendance",
  };
  const CHURCH_LIFE_VIEW_TITLE = {
    overview: "Overview",
    attendance: "Attendance",
    insights: "Insights",
    services: "Services",
    followups: "Care",
    ...(ENABLE_GROUPS_TIER ? { groups: "Groups" } : {}),
    prayer: "Prayer",
    apologies: "Apologies",
    events: "Events",
    broadcasts: "Broadcasts",
    ...(ENABLE_VOLUNTEERS_TIER ? { volunteers: "Volunteers" } : {}),
    children: "Children",
  };
  const CHURCH_LIFE_VIEW_PANELS = {
    overview: ["operationsViewOverview"],
    attendance: ["operationsViewAttendance"],
    insights: ["operationsViewInsights"],
    services: ["operationsViewServices"],
    followups: ["operationsViewFollowups"],
    ...(ENABLE_GROUPS_TIER ? { groups: ["operationsViewGroups"] } : {}),
    prayer: ["operationsViewPrayer"],
    apologies: ["operationsViewApologies"],
    events: ["operationsViewEvents"],
    broadcasts: ["operationsViewBroadcasts"],
    ...(ENABLE_VOLUNTEERS_TIER ? { volunteers: ["operationsViewVolunteers", "operationsViewSchedules"] } : {}),
    children: ["operationsViewChildren"],
  };
  const CHECKIN_DESK_MODES = ["door", "registration", "event", "kids"];
  const CHECKIN_DOOR_MODES = ["member", "visitor"];
  const CHECKIN_KIDS_ACTIONS = ["checkin", "pickup"];
  const CHECKIN_DESK_LIVE_LIMIT = 10;
  const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
  const EVENT_POSTER_SOURCE_MAX_BYTES = 20 * 1024 * 1024;
  const EVENT_POSTER_DATA_URL_MAX_LENGTH = 850000;

  const ADMIN_PORTAL_TABS = Object.keys(TAB_TITLE);
  const DEFAULT_ACCOUNTANT_TABS = ["dashboard", "transactions", "statements"];
  const ACCOUNTANT_TAB_LABELS = {
    dashboard: "Home",
    transactions: "Transactions",
    statements: "Statements",
    funds: "Funds",
    qr: "QR codes",
    members: "People",
  };

  const $ = (id) => document.getElementById(id);
  const $$ = (selector) => Array.from(document.querySelectorAll(selector));

  const el = {
    loadingScreen: $("loadingScreen"),
    authView: $("authView"),
    appView: $("appView"),
    authError: $("authError"),
    authStatus: $("authStatus"),
    loginForm: $("loginForm"),
    forgotPasswordBtn: $("forgotPasswordBtn"),
    credentialFields: $("credentialFields"),
    identifierInput: $("identifierInput"),
    passwordInput: $("passwordInput"),
    twoFactorFields: $("twoFactorFields"),
    twoFactorHint: $("twoFactorHint"),
    twoFactorCodeInput: $("twoFactorCodeInput"),
    twoFactorResendBtn: $("twoFactorResendBtn"),
    twoFactorBackBtn: $("twoFactorBackBtn"),
    loginBtn: $("loginBtn"),

    toastContainer: $("toastContainer"),
    confirmDialog: $("confirmDialog"),
    confirmTitle: $("confirmTitle"),
    confirmBody: $("confirmBody"),
    confirmOkBtn: $("confirmOkBtn"),
    confirmCancelBtn: $("confirmCancelBtn"),
    promptDialog: $("promptDialog"),
    promptTitle: $("promptTitle"),
    promptBody: $("promptBody"),
    promptDetail: $("promptDetail"),
    promptLabel: $("promptLabel"),
    promptInput: $("promptInput"),
    promptTextarea: $("promptTextarea"),
    promptOkBtn: $("promptOkBtn"),
    promptCancelBtn: $("promptCancelBtn"),

    navTabs: $("navTabs"),
    sidebar: $("sidebar"),
    sidebarOverlay: $("sidebarOverlay"),
    sidebarToggleBtn: $("sidebarToggleBtn"),
    pageKicker: $("pageKicker"),
    pageTitle: $("pageTitle"),
    churchName: $("churchName"),
    adminIdentity: $("adminIdentity"),
    refreshBtn: $("refreshBtn"),
    logoutBtn: $("logoutBtn"),
    statusInline: $("statusInline"),
    workspaceDock: $("workspaceDock"),
    workspaceDockLabel: $("workspaceDockLabel"),
    workspaceDockTitle: $("workspaceDockTitle"),
    workspaceDockActions: $("workspaceDockActions"),
    themeToggleBtn: $("themeToggleBtn"),

    statTodayTotal: $("statTodayTotal"),
    statWeekTotal: $("statWeekTotal"),
    statMonthTotal: $("statMonthTotal"),
    statDonors: $("statDonors"),
    statTransactions: $("statTransactions"),
    homeGrowthStatusBadge: $("homeGrowthStatusBadge"),
    homeHeroTitle: $("homeHeroTitle"),
    homeHeroContext: $("homeHeroContext"),
    homeHeroState: $("homeHeroState"),
    homeHeroSummary: $("homeHeroSummary"),
    homeHeroDateLine: $("homeHeroDateLine"),
    homeHeroLead: $("homeHeroLead"),
    homeReadinessTitle: $("homeReadinessTitle"),
    homeReadinessSummary: $("homeReadinessSummary"),
    homeReadinessService: $("homeReadinessService"),
    homeReadinessSchedule: $("homeReadinessSchedule"),
    homeReadinessProgressBar: $("homeReadinessProgressBar"),
    homeReadinessStatus: $("homeReadinessStatus"),
    homeReadinessVolunteer: $("homeReadinessVolunteer"),
    homeReadinessBtn: $("homeReadinessBtn"),
    homeMinistryAttendance: $("homeMinistryAttendance"),
    homeMinistryChildren: $("homeMinistryChildren"),
    homeMinistryVisitors: $("homeMinistryVisitors"),
    homeMinistryFollowupsDue: $("homeMinistryFollowupsDue"),
    homeFollowupQueue: $("homeFollowupQueue"),
    homeGivingTopFund: $("homeGivingTopFund"),
    homeGivingTodayBar: $("homeGivingTodayBar"),
    homeGivingMonthBar: $("homeGivingMonthBar"),
    homeHealthNote: $("homeHealthNote"),
    homeHealthSignals: $("homeHealthSignals"),
    homeChartNote: $("homeChartNote"),
    chartRangeSelect: $("chartRangeSelect"),
    chartSkeleton: $("chartSkeleton"),
    homeChartState: $("homeChartState"),
    donationChart: $("donationChart"),
    dashboardRecentBody: $("dashboardRecentBody"),
    dashboardRecentCount: $("dashboardRecentCount"),
    dashboardTotalsBody: $("dashboardTotalsBody"),
    financeWeeksSelect: $("financeWeeksSelect"),
    financeTrendCount: $("financeTrendCount"),
    financeTodayAmount: $("financeTodayAmount"),
    refreshFinanceBtn: $("refreshFinanceBtn"),
    connectPaystackBtn: $("connectPaystackBtn"),
    paystackSetupCard: $("paystackSetupCard"),
    paystackSetupMeta: $("paystackSetupMeta"),
    paystackSetupBadge: $("paystackSetupBadge"),
    paystackBankCodeInput: $("paystackBankCodeInput"),
    paystackAccountNumberInput: $("paystackAccountNumberInput"),
    paystackAccountNameText: $("paystackAccountNameText"),
    paystackPaymentMethodsText: $("paystackPaymentMethodsText"),
    verifyPaystackAccountBtn: $("verifyPaystackAccountBtn"),
    savePaystackSubaccountBtn: $("savePaystackSubaccountBtn"),
    disconnectPaystackBtn: $("disconnectPaystackBtn"),
    recordManualDonationBtn: $("recordManualDonationBtn"),
    recordExpenseBtn: $("recordExpenseBtn"),
    importStatementBtn: $("importStatementBtn"),
    statementImportFileInput: $("statementImportFileInput"),
    financeMeta: $("financeMeta"),
    financeThisMonthAmount: $("financeThisMonthAmount"),
    financePreviousMonthAmount: $("financePreviousMonthAmount"),
    financeAmountChange: $("financeAmountChange"),
    financeThisMonthDonors: $("financeThisMonthDonors"),
    financeDonorChange: $("financeDonorChange"),
    financeThisMonthTransactions: $("financeThisMonthTransactions"),
    financeTransactionChange: $("financeTransactionChange"),
    financeThisMonthExpenses: $("financeThisMonthExpenses"),
    financeExpenseChange: $("financeExpenseChange"),
    financeThisMonthNet: $("financeThisMonthNet"),
    financeNetChange: $("financeNetChange"),
    financeRecurringGross: $("financeRecurringGross"),
    financeReconcileStrip: $("financeReconcileStrip"),
    financeMonthlyGraph: $("financeMonthlyGraph"),
    financeProjectionMeta: $("financeProjectionMeta"),
    financeWeeklyTrendBody: $("financeWeeklyTrendBody"),
    financeRecentBody: $("financeRecentBody"),
    financeDonorSearchInput: $("financeDonorSearchInput"),
    financeDonorSourceSelect: $("financeDonorSourceSelect"),
    applyFinanceDonorFiltersBtn: $("applyFinanceDonorFiltersBtn"),
    financeDonorPrevBtn: $("financeDonorPrevBtn"),
    financeDonorNextBtn: $("financeDonorNextBtn"),
    financeDonorPageLabel: $("financeDonorPageLabel"),
    financeDonorsMeta: $("financeDonorsMeta"),
    financeDonorsBody: $("financeDonorsBody"),
    financeExpensesMeta: $("financeExpensesMeta"),
    financeExpensesBody: $("financeExpensesBody"),
    financeRecurringMeta: $("financeRecurringMeta"),
    financeRecurringBody: $("financeRecurringBody"),
    financeRecurringForm: $("financeRecurringForm"),
    financeRecurringFundSelect: $("financeRecurringFundSelect"),
    financeRecurringAmountInput: $("financeRecurringAmountInput"),
    financeRecurringFrequencySelect: $("financeRecurringFrequencySelect"),
    financeRecurringBillingDateInput: $("financeRecurringBillingDateInput"),
    financeRecurringCyclesInput: $("financeRecurringCyclesInput"),
    financeRecurringNotesInput: $("financeRecurringNotesInput"),
    financeRecurringSubmitBtn: $("financeRecurringSubmitBtn"),
    financeRecurringResult: $("financeRecurringResult"),
    financeRecurringResultActions: $("financeRecurringResultActions"),
    openFinanceRecurringCheckoutBtn: $("openFinanceRecurringCheckoutBtn"),
    copyFinanceRecurringCheckoutBtn: $("copyFinanceRecurringCheckoutBtn"),
    financeGivingLinksMeta: $("financeGivingLinksMeta"),
    financeGivingLinkForm: $("financeGivingLinkForm"),
    financeGivingLinkFundSelect: $("financeGivingLinkFundSelect"),
    financeGivingLinkAmountTypeSelect: $("financeGivingLinkAmountTypeSelect"),
    financeGivingLinkAmountFixedField: $("financeGivingLinkAmountFixedField"),
    financeGivingLinkAmountFixedInput: $("financeGivingLinkAmountFixedInput"),
    financeGivingLinkExpiresInput: $("financeGivingLinkExpiresInput"),
    financeGivingLinkMaxUsesInput: $("financeGivingLinkMaxUsesInput"),
    financeGivingLinkMessageInput: $("financeGivingLinkMessageInput"),
    financeGivingLinkSubmitBtn: $("financeGivingLinkSubmitBtn"),
    financeGivingLinkResult: $("financeGivingLinkResult"),
    financeGivingLinkActions: $("financeGivingLinkActions"),
    openFinanceGivingLinkBtn: $("openFinanceGivingLinkBtn"),
    copyFinanceGivingLinkBtn: $("copyFinanceGivingLinkBtn"),

    txSearchInput: $("txSearchInput"),
    txFundSelect: $("txFundSelect"),
    txChannelSelect: $("txChannelSelect"),
    txStatusSelect: $("txStatusSelect"),
    txFromInput: $("txFromInput"),
    txToInput: $("txToInput"),
    txLimitInput: $("txLimitInput"),
    applyTxFiltersBtn: $("applyTxFiltersBtn"),
    resetTxFiltersBtn: $("resetTxFiltersBtn"),
    exportTxBtn: $("exportTxBtn"),
    txRecordManualDonationBtn: $("txRecordManualDonationBtn"),
    txRecordExpenseBtn: $("txRecordExpenseBtn"),
    txMeta: $("txMeta"),
    transactionsBody: $("transactionsBody"),
    txPrevBtn: $("txPrevBtn"),
    txNextBtn: $("txNextBtn"),
    txPageLabel: $("txPageLabel"),

    statementFromInput: $("statementFromInput"),
    statementToInput: $("statementToInput"),
    statementAllStatusesInput: $("statementAllStatusesInput"),
    statementPresetBtns: $$("[data-statement-preset]"),
    loadStatementBtn: $("loadStatementBtn"),
    openStatementPrintBtn: $("openStatementPrintBtn"),
    downloadStatementBtn: $("downloadStatementBtn"),
    statementDonationTotal: $("statementDonationTotal"),
    statementFeeTotal: $("statementFeeTotal"),
    statementPayfastFeeTotal: $("statementPayfastFeeTotal"),
    statementNetReceivedTotal: $("statementNetReceivedTotal"),
    statementTotalCharged: $("statementTotalCharged"),
    statementTxCount: $("statementTxCount"),
    statementExpenseTotal: $("statementExpenseTotal"),
    statementNetAfterExpenses: $("statementNetAfterExpenses"),
    statementExpenseCount: $("statementExpenseCount"),
    statementMeta: $("statementMeta"),
    statementExpensesMeta: $("statementExpensesMeta"),
    statementTicketsSection: $("statementTicketsSection"),
    statementTicketsMeta: $("statementTicketsMeta"),
    statementTicketsDonationTotal: $("statementTicketsDonationTotal"),
    statementTicketsFeeTotal: $("statementTicketsFeeTotal"),
    statementTicketsPayfastFeeTotal: $("statementTicketsPayfastFeeTotal"),
    statementTicketsNetReceivedTotal: $("statementTicketsNetReceivedTotal"),
    statementTicketsTotalCharged: $("statementTicketsTotalCharged"),
    statementTicketsTxCount: $("statementTicketsTxCount"),
    statementByFundBody: $("statementByFundBody"),
    statementByMethodBody: $("statementByMethodBody"),
    statementExpenseByCategoryBody: $("statementExpenseByCategoryBody"),
    statementExpenseRowsBody: $("statementExpenseRowsBody"),

    refreshFundsBtn: $("refreshFundsBtn"),
    createFundForm: $("createFundForm"),
    fundNameInput: $("fundNameInput"),
    fundCodeInput: $("fundCodeInput"),
    fundActiveInput: $("fundActiveInput"),
    createFundBtn: $("createFundBtn"),
    fundsBody: $("fundsBody"),

    qrForm: $("qrForm"),
    qrFundSelect: $("qrFundSelect"),
    qrAmountInput: $("qrAmountInput"),
    generateQrBtn: $("generateQrBtn"),
    qrCard: $("qrCard"),
    qrPayloadValue: $("qrPayloadValue"),
    qrDeepLink: $("qrDeepLink"),
    qrWebLink: $("qrWebLink"),
    copyPayloadBtn: $("copyPayloadBtn"),
    copyWebLinkBtn: $("copyWebLinkBtn"),
    shareQrBtn: $("shareQrBtn"),
    downloadQrBtn: $("downloadQrBtn"),

    memberSearchInput: $("memberSearchInput"),
    memberRoleSelect: $("memberRoleSelect"),
    memberLimitInput: $("memberLimitInput"),
    applyMemberFiltersBtn: $("applyMemberFiltersBtn"),
    exportMembersBtn: $("exportMembersBtn"),
    memberPrevBtn: $("memberPrevBtn"),
    memberNextBtn: $("memberNextBtn"),
    memberPageLabel: $("memberPageLabel"),
    memberSortButtons: $$("[data-member-sort]"),
    refreshMembersBtn: $("refreshMembersBtn"),
    memberMeta: $("memberMeta"),
    membersBody: $("membersBody"),
    memberRecordDialog: $("memberRecordDialog"),
    memberRecordCloseBtn: $("memberRecordCloseBtn"),
    memberDetailTitle: $("memberDetailTitle"),
    memberDetailMeta: $("memberDetailMeta"),
    memberDetailBody: $("memberDetailBody"),
    operationsServiceDialog: $("operationsServiceDialog"),
    operationsServiceDialogLabel: $("operationsServiceDialogLabel"),
    operationsServiceDialogTitle: $("operationsServiceDialogTitle"),
    operationsServiceDialogMeta: $("operationsServiceDialogMeta"),
    operationsServiceDialogCloseBtn: $("operationsServiceDialogCloseBtn"),
    operationsServiceForm: $("operationsServiceForm"),
    operationsServiceIdInput: $("operationsServiceIdInput"),
    operationsServiceNameInput: $("operationsServiceNameInput"),
    operationsServiceDateInput: $("operationsServiceDateInput"),
    operationsServiceStartsAtInput: $("operationsServiceStartsAtInput"),
    operationsServiceEndsAtInput: $("operationsServiceEndsAtInput"),
    operationsServiceLocationInput: $("operationsServiceLocationInput"),
    operationsServiceStatusSelect: $("operationsServiceStatusSelect"),
    operationsServiceResetBtn: $("operationsServiceResetBtn"),
    operationsServiceSubmitBtn: $("operationsServiceSubmitBtn"),
    operationsEventDialog: $("operationsEventDialog"),
    operationsEventDialogLabel: $("operationsEventDialogLabel"),
    operationsEventDialogTitle: $("operationsEventDialogTitle"),
    operationsEventDialogMeta: $("operationsEventDialogMeta"),
    operationsEventDialogCloseBtn: $("operationsEventDialogCloseBtn"),
    operationsPanel: $("panel-operations"),
    refreshOperationsBtn: $("refreshOperationsBtn"),
    operationsTitle: $("operationsTitle"),
    operationsMeta: $("operationsMeta"),
    operationsShellChip: $("operationsShellChip"),
    operationsOverviewServiceTitle: $("operationsOverviewServiceTitle"),
    operationsOverviewServiceMeta: $("operationsOverviewServiceMeta"),
    operationsOverviewServiceBadge: $("operationsOverviewServiceBadge"),
    operationsOverviewServiceNote: $("operationsOverviewServiceNote"),
    operationsOverviewPrimaryBtn: $("operationsOverviewPrimaryBtn"),
    operationsOverviewSecondaryBtn: $("operationsOverviewSecondaryBtn"),
    operationsOverviewActionsMeta: $("operationsOverviewActionsMeta"),
    operationsOverviewServicesBtn: $("operationsOverviewServicesBtn"),
    operationsOverviewKidsBtn: $("operationsOverviewKidsBtn"),
    operationsOverviewCareBtn: $("operationsOverviewCareBtn"),
    operationsOverviewCommsBtn: $("operationsOverviewCommsBtn"),
    operationsOverviewRecentMeta: $("operationsOverviewRecentMeta"),
    operationsOverviewQueueMeta: $("operationsOverviewQueueMeta"),
    communicationsGuideCard: $("communicationsGuideCard"),
    communicationsFollowupsStack: $("communicationsFollowupsStack"),
    communicationsVisitorsCard: $("communicationsVisitorsCard"),
    communicationsBroadcastsStack: $("communicationsBroadcastsStack"),
    communicationsMessagingCard: $("communicationsMessagingCard"),
    operationsFollowupsTitle: $("operationsFollowupsTitle"),
    operationsFollowupDetailTitle: $("operationsFollowupDetailTitle"),
    operationsFollowupDetailMeta: $("operationsFollowupDetailMeta"),
    operationsFollowupDetailBody: $("operationsFollowupDetailBody"),
    operationsFollowupCloseBtn: $("operationsFollowupCloseBtn"),
    operationsFollowupOpenPeopleBtn: $("operationsFollowupOpenPeopleBtn"),
    operationsFollowupCreateForm: $("operationsFollowupCreateForm"),
    operationsFollowupCreateTitleInput: $("operationsFollowupCreateTitleInput"),
    operationsFollowupCreateMemberRefInput: $("operationsFollowupCreateMemberRefInput"),
    operationsFollowupCreateVisitorNameInput: $("operationsFollowupCreateVisitorNameInput"),
    operationsFollowupCreateDueAtInput: $("operationsFollowupCreateDueAtInput"),
    operationsFollowupCreateDetailsInput: $("operationsFollowupCreateDetailsInput"),
    operationsFollowupCreateSubmitBtn: $("operationsFollowupCreateSubmitBtn"),
    operationsFollowupMembersCard: $("operationsFollowupMembersCard"),
    operationsFollowupMembersMeta: $("operationsFollowupMembersMeta"),
    operationsFollowupMembersBody: $("operationsFollowupMembersBody"),
    operationsFollowupsClosedMonth: $("operationsFollowupsClosedMonth"),
    operationsFollowupsAvgCloseDays: $("operationsFollowupsAvgCloseDays"),
    operationsFollowupsTableTitle: $("operationsFollowupsTableTitle"),
    operationsFollowupsCount: $("operationsFollowupsCount"),
    operationsFollowupFilterStrip: $("operationsFollowupFilterStrip"),
    operationsFollowupFilterOpenBtn: $("operationsFollowupFilterOpenBtn"),
    operationsFollowupFilterClosedBtn: $("operationsFollowupFilterClosedBtn"),
    operationsFollowupFilterAllBtn: $("operationsFollowupFilterAllBtn"),
    operationsFollowupsVisibleMeta: $("operationsFollowupsVisibleMeta"),
    operationsFollowupsPager: $("operationsFollowupsPager"),
    operationsFollowupsPrevBtn: $("operationsFollowupsPrevBtn"),
    operationsFollowupsPageLabel: $("operationsFollowupsPageLabel"),
    operationsFollowupsNextBtn: $("operationsFollowupsNextBtn"),
    operationsCareTimelineBody: $("operationsCareTimelineBody"),
    operationsFollowupsAdvancedDetails: $("operationsFollowupsAdvancedDetails"),
    operationsAttendanceMeta: $("operationsAttendanceMeta"),
    refreshOperationsAttendanceBtn: $("refreshOperationsAttendanceBtn"),
    operationsAttendanceTrendMeta: $("operationsAttendanceTrendMeta"),
    operationsAttendanceTrendChart: $("operationsAttendanceTrendChart"),
    operationsAttendanceRecordsMeta: $("operationsAttendanceRecordsMeta"),
    operationsAttendanceTracked: $("operationsAttendanceTracked"),
    operationsAttendanceAverage: $("operationsAttendanceAverage"),
    operationsAttendancePeak: $("operationsAttendancePeak"),
    operationsAttendanceLatest: $("operationsAttendanceLatest"),
    operationsAttendanceForm: $("operationsAttendanceForm"),
    operationsAttendanceServiceSelect: $("operationsAttendanceServiceSelect"),
    operationsAttendanceDateInput: $("operationsAttendanceDateInput"),
    operationsAttendanceTotalInput: $("operationsAttendanceTotalInput"),
    operationsAttendanceAdultsInput: $("operationsAttendanceAdultsInput"),
    operationsAttendanceYouthInput: $("operationsAttendanceYouthInput"),
    operationsAttendanceChildrenInput: $("operationsAttendanceChildrenInput"),
    operationsAttendanceGuestsInput: $("operationsAttendanceGuestsInput"),
    operationsAttendanceNotesInput: $("operationsAttendanceNotesInput"),
    operationsAttendanceSubmitBtn: $("operationsAttendanceSubmitBtn"),
    operationsAttendanceHistoryBody: $("operationsAttendanceHistoryBody"),
    operationsInsightsMeta: $("operationsInsightsMeta"),
    operationsInsightsRetention: $("operationsInsightsRetention"),
    operationsServicesMeta: $("operationsServicesMeta"),
    operationsServicesCount: $("operationsServicesCount"),
    operationsServicesModeSelect: $("operationsServicesModeSelect"),
    operationsServicesDeskOpenBtn: $("operationsServicesDeskOpenBtn"),
    operationsServicesQuickMeta: $("operationsServicesQuickMeta"),
    operationsServicesQuickPrimary: $("operationsServicesQuickPrimary"),
    operationsServicesQuickSecondary: $("operationsServicesQuickSecondary"),
    operationsServicesAdvancedDetails: $("operationsServicesAdvancedDetails"),
    createServiceBtn: $("createServiceBtn"),
    registerDoorPersonBtn: $("registerDoorPersonBtn"),
    operationsCheckinDeskCard: $("operationsCheckinDeskCard"),
    operationsDeskTitle: $("operationsDeskTitle"),
    operationsDeskMeta: $("operationsDeskMeta"),
    operationsDeskResetBtn: $("operationsDeskResetBtn"),
    operationsDeskServiceSelect: $("operationsDeskServiceSelect"),
    operationsDeskLiveRefreshBtn: $("operationsDeskLiveRefreshBtn"),
    operationsDeskFocusKicker: $("operationsDeskFocusKicker"),
    operationsDeskFocusTitle: $("operationsDeskFocusTitle"),
    operationsDeskFocusMeta: $("operationsDeskFocusMeta"),
    operationsDeskFocusBadge: $("operationsDeskFocusBadge"),
    operationsDeskFocusContext: $("operationsDeskFocusContext"),
    operationsDeskDoorPanel: $("operationsDeskDoorPanel"),
    operationsDeskDoorMemberForm: $("operationsDeskDoorMemberForm"),
    operationsDeskDoorVisitorForm: $("operationsDeskDoorVisitorForm"),
    operationsDeskMemberRefInput: $("operationsDeskMemberRefInput"),
    operationsDeskDoorMemberNotesInput: $("operationsDeskDoorMemberNotesInput"),
    operationsDeskVisitorNameInput: $("operationsDeskVisitorNameInput"),
    operationsDeskVisitorPhoneInput: $("operationsDeskVisitorPhoneInput"),
    operationsDeskVisitorEmailInput: $("operationsDeskVisitorEmailInput"),
    operationsDeskVisitorDateOfBirthInput: $("operationsDeskVisitorDateOfBirthInput"),
    operationsDeskVisitorAddressInput: $("operationsDeskVisitorAddressInput"),
    operationsDeskVisitorCameWithInput: $("operationsDeskVisitorCameWithInput"),
    operationsDeskVisitorHeardAboutInput: $("operationsDeskVisitorHeardAboutInput"),
    operationsDeskVisitorNotesInput: $("operationsDeskVisitorNotesInput"),
    operationsDeskRegistrationPanel: $("operationsDeskRegistrationPanel"),
    operationsDeskRegistrationForm: $("operationsDeskRegistrationForm"),
    operationsDeskRegisterFullNameInput: $("operationsDeskRegisterFullNameInput"),
    operationsDeskRegisterPhoneInput: $("operationsDeskRegisterPhoneInput"),
    operationsDeskRegisterEmailInput: $("operationsDeskRegisterEmailInput"),
    operationsDeskRegisterDateOfBirthInput: $("operationsDeskRegisterDateOfBirthInput"),
    operationsDeskRegisterAddressLine1Input: $("operationsDeskRegisterAddressLine1Input"),
    operationsDeskRegisterSuburbInput: $("operationsDeskRegisterSuburbInput"),
    operationsDeskRegisterCityInput: $("operationsDeskRegisterCityInput"),
    operationsDeskRegisterProvinceInput: $("operationsDeskRegisterProvinceInput"),
    operationsDeskRegisterPostalCodeInput: $("operationsDeskRegisterPostalCodeInput"),
    operationsDeskRegisterCountryInput: $("operationsDeskRegisterCountryInput"),
    operationsDeskEventPanel: $("operationsDeskEventPanel"),
    operationsDeskEventForm: $("operationsDeskEventForm"),
    operationsDeskEventSelect: $("operationsDeskEventSelect"),
    operationsDeskEventRefreshBtn: $("operationsDeskEventRefreshBtn"),
    operationsDeskEventTicketTokenInput: $("operationsDeskEventTicketTokenInput"),
    operationsDeskEventRegistrationIdInput: $("operationsDeskEventRegistrationIdInput"),
    operationsDeskEventRegistrationKindSelect: $("operationsDeskEventRegistrationKindSelect"),
    operationsDeskKidsPanel: $("operationsDeskKidsPanel"),
    operationsDeskKidsCheckinForm: $("operationsDeskKidsCheckinForm"),
    operationsDeskKidsPickupForm: $("operationsDeskKidsPickupForm"),
    operationsDeskKidsSourceSelect: $("operationsDeskKidsSourceSelect"),
    operationsDeskKidsParentRefInput: $("operationsDeskKidsParentRefInput"),
    operationsDeskKidsLookupBtn: $("operationsDeskKidsLookupBtn"),
    operationsDeskKidsRosterMeta: $("operationsDeskKidsRosterMeta"),
    operationsDeskKidsChildSelect: $("operationsDeskKidsChildSelect"),
    operationsDeskKidsCheckInMethodSelect: $("operationsDeskKidsCheckInMethodSelect"),
    operationsDeskKidsChildNameInput: $("operationsDeskKidsChildNameInput"),
    operationsDeskKidsParentNameInput: $("operationsDeskKidsParentNameInput"),
    operationsDeskKidsParentPhoneInput: $("operationsDeskKidsParentPhoneInput"),
    operationsDeskKidsParentEmailInput: $("operationsDeskKidsParentEmailInput"),
    operationsDeskKidsCheckInNotesInput: $("operationsDeskKidsCheckInNotesInput"),
    operationsDeskKidsPickupSelect: $("operationsDeskKidsPickupSelect"),
    operationsDeskKidsCheckoutMethodSelect: $("operationsDeskKidsCheckoutMethodSelect"),
    operationsDeskKidsCheckoutNotesInput: $("operationsDeskKidsCheckoutNotesInput"),
    operationsDeskResult: $("operationsDeskResult"),
    operationsDeskLiveMeta: $("operationsDeskLiveMeta"),
    operationsDeskLiveSummary: $("operationsDeskLiveSummary"),
    operationsDeskLiveBody: $("operationsDeskLiveBody"),
    operationsFollowupsMeta: $("operationsFollowupsMeta"),
    createFollowupBtn: $("createFollowupBtn"),
    runAutoFollowupsBtn: $("runAutoFollowupsBtn"),
    operationsVisitorsTitle: $("operationsVisitorsTitle"),
    operationsVisitorsContext: $("operationsVisitorsContext"),
    operationsVisitorsIntro: $("operationsVisitorsIntro"),
    operationsAutoFollowupsMeta: $("operationsAutoFollowupsMeta"),
    operationsAutoFollowupsBody: $("operationsAutoFollowupsBody"),
    operationsPrayerMeta: $("operationsPrayerMeta"),
    operationsPrayerFocusKicker: $("operationsPrayerFocusKicker"),
    operationsPrayerFocusTitle: $("operationsPrayerFocusTitle"),
    operationsPrayerFocusMeta: $("operationsPrayerFocusMeta"),
    operationsPrayerFocusBadge: $("operationsPrayerFocusBadge"),
    operationsPrayerFocusContext: $("operationsPrayerFocusContext"),
    operationsPrayerCareBtn: $("operationsPrayerCareBtn"),
    operationsPrayerListBtn: $("operationsPrayerListBtn"),
    operationsApologiesMeta: $("operationsApologiesMeta"),
    operationsApologiesOpen: $("operationsApologiesOpen"),
    operationsApologiesToday: $("operationsApologiesToday"),
    operationsApologiesResolved: $("operationsApologiesResolved"),
    operationsApologiesBody: $("operationsApologiesBody"),
    operationsEventsMeta: $("operationsEventsMeta"),
    operationsEventsFocusKicker: $("operationsEventsFocusKicker"),
    operationsEventsFocusTitle: $("operationsEventsFocusTitle"),
    operationsEventsFocusMeta: $("operationsEventsFocusMeta"),
    operationsEventsFocusBadge: $("operationsEventsFocusBadge"),
    operationsEventsFocusContext: $("operationsEventsFocusContext"),
    operationsEventsDeskBtn: $("operationsEventsDeskBtn"),
    operationsEventsDraftTotal: $("operationsEventsDraftTotal"),
    operationsEventsPublishedTotal: $("operationsEventsPublishedTotal"),
    operationsEventsTicketedTotal: $("operationsEventsTicketedTotal"),
    operationsEventsDeskReadyTotal: $("operationsEventsDeskReadyTotal"),
    refreshOperationsEventsBtn: $("refreshOperationsEventsBtn"),
    openOperationsEventDialogBtn: $("openOperationsEventDialogBtn"),
    openOperationsEventLaunchBtn: $("openOperationsEventLaunchBtn"),
    operationsEventsTableBtn: $("operationsEventsTableBtn"),
    operationsEventResetBtn: $("operationsEventResetBtn"),
    operationsEventForm: $("operationsEventForm"),
    operationsEventIdInput: $("operationsEventIdInput"),
    operationsEventTitleInput: $("operationsEventTitleInput"),
    operationsEventDateInput: $("operationsEventDateInput"),
    operationsEventStartsAtInput: $("operationsEventStartsAtInput"),
    operationsEventEndsAtInput: $("operationsEventEndsAtInput"),
    operationsEventVenueInput: $("operationsEventVenueInput"),
    operationsEventPosterFileInput: $("operationsEventPosterFileInput"),
    operationsEventPosterUrlInput: $("operationsEventPosterUrlInput"),
    operationsEventPosterHelp: $("operationsEventPosterHelp"),
    operationsEventPosterPreview: $("operationsEventPosterPreview"),
    operationsEventPosterClearBtn: $("operationsEventPosterClearBtn"),
    operationsEventStatusSelect: $("operationsEventStatusSelect"),
    operationsEventCapacityInput: $("operationsEventCapacityInput"),
    operationsEventPriceInput: $("operationsEventPriceInput"),
    operationsEventIsTicketedInput: $("operationsEventIsTicketedInput"),
    operationsEventNotifyOnPublishInput: $("operationsEventNotifyOnPublishInput"),
    operationsEventDescriptionInput: $("operationsEventDescriptionInput"),
    operationsEventShareMeta: $("operationsEventShareMeta"),
    operationsEventShareBtn: $("operationsEventShareBtn"),
    operationsEventCopyLinkBtn: $("operationsEventCopyLinkBtn"),
    operationsEventOpenPublicLink: $("operationsEventOpenPublicLink"),
    operationsEventSubmitBtn: $("operationsEventSubmitBtn"),
    operationsEventsBody: $("operationsEventsBody"),
    operationsBroadcastsMeta: $("operationsBroadcastsMeta"),
    sendBroadcastBtn: $("sendBroadcastBtn"),
    operationsBroadcastsTitle: $("operationsBroadcastsTitle"),
    operationsBroadcastLibraryBtn: $("operationsBroadcastLibraryBtn"),
    operationsBroadcastAudiencesBody: $("operationsBroadcastAudiencesBody"),
    operationsBroadcastAudienceCreateBtn: $("operationsBroadcastAudienceCreateBtn"),
    operationsMessagingAudiencesTitle: $("operationsMessagingAudiencesTitle"),
    operationsMessagingTemplatesTitle: $("operationsMessagingTemplatesTitle"),
    operationsBroadcastTemplatesBody: $("operationsBroadcastTemplatesBody"),
    operationsBroadcastTemplateCreateBtn: $("operationsBroadcastTemplateCreateBtn"),
    communicationsBroadcastDialog: $("communicationsBroadcastDialog"),
    communicationsBroadcastDialogCloseBtn: $("communicationsBroadcastDialogCloseBtn"),
    communicationsBroadcastForm: $("communicationsBroadcastForm"),
    communicationsBroadcastTemplateSelect: $("communicationsBroadcastTemplateSelect"),
    communicationsBroadcastAudienceSelect: $("communicationsBroadcastAudienceSelect"),
    communicationsBroadcastTitleInput: $("communicationsBroadcastTitleInput"),
    communicationsBroadcastBodyInput: $("communicationsBroadcastBodyInput"),
    communicationsBroadcastSegmentKeySelect: $("communicationsBroadcastSegmentKeySelect"),
    communicationsBroadcastSegmentTagInput: $("communicationsBroadcastSegmentTagInput"),
    communicationsBroadcastCancelBtn: $("communicationsBroadcastCancelBtn"),
    communicationsBroadcastSubmitBtn: $("communicationsBroadcastSubmitBtn"),
    communicationsAudienceDialog: $("communicationsAudienceDialog"),
    communicationsAudienceDialogCloseBtn: $("communicationsAudienceDialogCloseBtn"),
    communicationsAudienceForm: $("communicationsAudienceForm"),
    communicationsAudienceNameInput: $("communicationsAudienceNameInput"),
    communicationsAudienceSegmentKeySelect: $("communicationsAudienceSegmentKeySelect"),
    communicationsAudienceSegmentTagInput: $("communicationsAudienceSegmentTagInput"),
    communicationsAudienceDescriptionInput: $("communicationsAudienceDescriptionInput"),
    communicationsAudienceCancelBtn: $("communicationsAudienceCancelBtn"),
    communicationsAudienceSubmitBtn: $("communicationsAudienceSubmitBtn"),
    communicationsTemplateDialog: $("communicationsTemplateDialog"),
    communicationsTemplateDialogCloseBtn: $("communicationsTemplateDialogCloseBtn"),
    communicationsTemplateForm: $("communicationsTemplateForm"),
    communicationsTemplateNameInput: $("communicationsTemplateNameInput"),
    communicationsTemplateSegmentKeySelect: $("communicationsTemplateSegmentKeySelect"),
    communicationsTemplateSegmentTagInput: $("communicationsTemplateSegmentTagInput"),
    communicationsTemplateTitleInput: $("communicationsTemplateTitleInput"),
    communicationsTemplateBodyInput: $("communicationsTemplateBodyInput"),
    communicationsTemplateCancelBtn: $("communicationsTemplateCancelBtn"),
    communicationsTemplateSubmitBtn: $("communicationsTemplateSubmitBtn"),
    operationsVolunteersMeta: $("operationsVolunteersMeta"),
    operationsVolunteersFocusKicker: $("operationsVolunteersFocusKicker"),
    operationsVolunteersFocusTitle: $("operationsVolunteersFocusTitle"),
    operationsVolunteersFocusMeta: $("operationsVolunteersFocusMeta"),
    operationsVolunteersFocusBadge: $("operationsVolunteersFocusBadge"),
    operationsVolunteersFocusContext: $("operationsVolunteersFocusContext"),
    operationsVolunteersSchedulesBtn: $("operationsVolunteersSchedulesBtn"),
    operationsVolunteersRunSheetBtn: $("operationsVolunteersRunSheetBtn"),
    operationsVolunteersSetupBtn: $("operationsVolunteersSetupBtn"),
    operationsVolunteersReviewsBtn: $("operationsVolunteersReviewsBtn"),
    operationsSchedulesMeta: $("operationsSchedulesMeta"),
    createGroupBtn: $("createGroupBtn"),
    operationsGroupsMeta: $("operationsGroupsMeta"),
    operationsGroupsTotal: $("operationsGroupsTotal"),
    operationsGroupsActive: $("operationsGroupsActive"),
    operationsGroupsMembers: $("operationsGroupsMembers"),
    operationsGroupsMeetings: $("operationsGroupsMeetings"),
    operationsGroupsCount: $("operationsGroupsCount"),
    operationsGroupsBody: $("operationsGroupsBody"),
    operationsGroupsAdvancedDetails: $("operationsGroupsAdvancedDetails"),
    operationsGroupDetailMeta: $("operationsGroupDetailMeta"),
    operationsGroupToggleBtn: $("operationsGroupToggleBtn"),
    operationsGroupMembersBody: $("operationsGroupMembersBody"),
    operationsGroupMeetingsBody: $("operationsGroupMeetingsBody"),
    operationsChildrenMeta: $("operationsChildrenMeta"),
    addChildProfileBtn: $("addChildProfileBtn"),
    walkInChildCheckinBtn: $("walkInChildCheckinBtn"),
    operationsChildrenProfiles: $("operationsChildrenProfiles"),
    operationsChildrenHousehold: $("operationsChildrenHousehold"),
    operationsChildrenWalkIns: $("operationsChildrenWalkIns"),
    operationsChildrenOpenCheckins: $("operationsChildrenOpenCheckins"),
    operationsChildrenFocusKicker: $("operationsChildrenFocusKicker"),
    operationsChildrenFocusTitle: $("operationsChildrenFocusTitle"),
    operationsChildrenFocusMeta: $("operationsChildrenFocusMeta"),
    operationsChildrenFocusBadge: $("operationsChildrenFocusBadge"),
    operationsChildrenFocusContext: $("operationsChildrenFocusContext"),
    operationsChildrenPickupBtn: $("operationsChildrenPickupBtn"),
    operationsChildrenSearchInput: $("operationsChildrenSearchInput"),
    operationsChildrenSourceFilter: $("operationsChildrenSourceFilter"),
    operationsChildrenFiltersResetBtn: $("operationsChildrenFiltersResetBtn"),
    operationsChildrenListMeta: $("operationsChildrenListMeta"),
    operationsChildrenRosterMeta: $("operationsChildrenRosterMeta"),
    operationsChildrenBody: $("operationsChildrenBody"),
    operationsChildrenCheckinsBody: $("operationsChildrenCheckinsBody"),
    operationsChildrenDialog: $("operationsChildrenDialog"),
    operationsChildrenLaunchBtn: $("operationsChildrenLaunchBtn"),
    operationsChildrenRosterBtn: $("operationsChildrenRosterBtn"),
    operationsGroupDialog: $("operationsGroupDialog"),
    operationsGroupDialogLabel: $("operationsGroupDialogLabel"),
    operationsGroupDialogTitle: $("operationsGroupDialogTitle"),
    operationsGroupDialogMeta: $("operationsGroupDialogMeta"),
    operationsGroupDialogCloseBtn: $("operationsGroupDialogCloseBtn"),
    operationsGroupForm: $("operationsGroupForm"),
    operationsGroupNameInput: $("operationsGroupNameInput"),
    operationsGroupTypeSelect: $("operationsGroupTypeSelect"),
    operationsGroupLocationInput: $("operationsGroupLocationInput"),
    operationsGroupDescriptionInput: $("operationsGroupDescriptionInput"),
    operationsGroupResetBtn: $("operationsGroupResetBtn"),
    operationsGroupSubmitBtn: $("operationsGroupSubmitBtn"),
    operationsChildrenEditorCard: $("operationsChildrenEditorCard"),
    operationsChildrenEditorLabel: $("operationsChildrenEditorLabel"),
    operationsChildrenEditorTitle: $("operationsChildrenEditorTitle"),
    operationsChildrenEditorCancelBtn: $("operationsChildrenEditorCancelBtn"),
    operationsChildrenEditorMeta: $("operationsChildrenEditorMeta"),
    operationsChildrenEditorContext: $("operationsChildrenEditorContext"),
    operationsChildrenEditorForm: $("operationsChildrenEditorForm"),
    operationsChildrenParentLookupSection: $("operationsChildrenParentLookupSection"),
    operationsChildrenParentRefInput: $("operationsChildrenParentRefInput"),
    operationsChildrenParentLookupBtn: $("operationsChildrenParentLookupBtn"),
    operationsChildrenParentSummary: $("operationsChildrenParentSummary"),
    operationsChildrenChildNameInput: $("operationsChildrenChildNameInput"),
    operationsChildrenDateOfBirthInput: $("operationsChildrenDateOfBirthInput"),
    operationsChildrenRelationshipInput: $("operationsChildrenRelationshipInput"),
    operationsChildrenSchoolGradeInput: $("operationsChildrenSchoolGradeInput"),
    operationsChildrenWalkInFields: $("operationsChildrenWalkInFields"),
    operationsChildrenParentNameInput: $("operationsChildrenParentNameInput"),
    operationsChildrenParentPhoneInput: $("operationsChildrenParentPhoneInput"),
    operationsChildrenParentEmailInput: $("operationsChildrenParentEmailInput"),
    operationsChildrenEditorResetBtn: $("operationsChildrenEditorResetBtn"),
    operationsChildrenEditorSaveBtn: $("operationsChildrenEditorSaveBtn"),
    operationsAttendance: $("operationsAttendance"),
    operationsAttendanceDelta: $("operationsAttendanceDelta"),
    operationsChildren: $("operationsChildren"),
    operationsChildrenDelta: $("operationsChildrenDelta"),
    operationsVisitors: $("operationsVisitors"),
    operationsVisitorsDelta: $("operationsVisitorsDelta"),
    operationsVisitorFollowups: $("operationsVisitorFollowups"),
    operationsVisitorFollowupsMeta: $("operationsVisitorFollowupsMeta"),
    operationsTrendChart: $("operationsTrendChart"),
    operationsTrendBody: $("operationsTrendBody"),
    operationsQueueBody: $("operationsQueueBody"),
    operationsInsightsAvgAttendance: $("operationsInsightsAvgAttendance"),
    operationsInsightsFocusKicker: $("operationsInsightsFocusKicker"),
    operationsInsightsFocusTitle: $("operationsInsightsFocusTitle"),
    operationsInsightsFocusMeta: $("operationsInsightsFocusMeta"),
    operationsInsightsFocusBadge: $("operationsInsightsFocusBadge"),
    operationsInsightsFocusContext: $("operationsInsightsFocusContext"),
    operationsInsightsCareBtn: $("operationsInsightsCareBtn"),
    operationsInsightsCommsBtn: $("operationsInsightsCommsBtn"),
    operationsInsightsAvgFirstTime: $("operationsInsightsAvgFirstTime"),
    operationsInsightsReturning: $("operationsInsightsReturning"),
    operationsInsightsAttendanceDelta: $("operationsInsightsAttendanceDelta"),
    operationsInsightsParticipation: $("operationsInsightsParticipation"),
    operationsInsightsGiving: $("operationsInsightsGiving"),
    operationsInsightsTrendBody: $("operationsInsightsTrendBody"),
    operationsInsightsRiskBody: $("operationsInsightsRiskBody"),
    operationsServicesBody: $("operationsServicesBody"),
    operationsFollowupsOpen: $("operationsFollowupsOpen"),
    operationsFollowupsUrgent: $("operationsFollowupsUrgent"),
    operationsFollowupsMine: $("operationsFollowupsMine"),
    operationsFollowupsBody: $("operationsFollowupsBody"),
    operationsPrayerNew: $("operationsPrayerNew"),
    operationsPrayerInProgress: $("operationsPrayerInProgress"),
    operationsPrayerMine: $("operationsPrayerMine"),
    operationsPrayerClosed: $("operationsPrayerClosed"),
    operationsPrayerBody: $("operationsPrayerBody"),
    operationsBroadcastsTotal: $("operationsBroadcastsTotal"),
    operationsBroadcastsAudience: $("operationsBroadcastsAudience"),
    operationsBroadcastsSent: $("operationsBroadcastsSent"),
    operationsBroadcastsFailed: $("operationsBroadcastsFailed"),
    operationsBroadcastsBody: $("operationsBroadcastsBody"),
    operationsVolunteersOpenTerms: $("operationsVolunteersOpenTerms"),
    operationsVolunteersReviewsDue: $("operationsVolunteersReviewsDue"),
    operationsVolunteersHighLoad: $("operationsVolunteersHighLoad"),
    operationsVolunteersOverload: $("operationsVolunteersOverload"),
    operationsVolunteersBody: $("operationsVolunteersBody"),
    operationsVolunteerScheduleBody: $("operationsVolunteerScheduleBody"),
    operationsVolunteerMinistriesBody: $("operationsVolunteerMinistriesBody"),
    operationsVolunteerRolesBody: $("operationsVolunteerRolesBody"),
    operationsVolunteerReviewsBody: $("operationsVolunteerReviewsBody"),
    operationsVolunteerAuditBody: $("operationsVolunteerAuditBody"),
    operationsSchedulesToday: $("operationsSchedulesToday"),
    operationsSchedulesAssignments: $("operationsSchedulesAssignments"),
    operationsSchedulesServed: $("operationsSchedulesServed"),
    operationsSchedulesNoShow: $("operationsSchedulesNoShow"),
    operationsSchedulesBody: $("operationsSchedulesBody"),

    churchSummary: $("churchSummary"),
    churchForm: $("churchForm"),
    churchNameInput: $("churchNameInput"),
    joinCodeInput: $("joinCodeInput"),
    churchLogoFileInput: $("churchLogoFileInput"),
    churchLogoUrlInput: $("churchLogoUrlInput"),
    churchLogoPreviewImg: $("churchLogoPreviewImg"),
    churchLogoPreviewFallback: $("churchLogoPreviewFallback"),
    churchGivingLinkInput: $("churchGivingLinkInput"),
    copyChurchGivingLinkBtn: $("copyChurchGivingLinkBtn"),
    openChurchGivingLinkBtn: $("openChurchGivingLinkBtn"),
    saveChurchBtn: $("saveChurchBtn"),
    adminProfileForm: $("adminProfileForm"),
    adminFullNameInput: $("adminFullNameInput"),
    adminPhoneInput: $("adminPhoneInput"),
    adminEmailInput: $("adminEmailInput"),
    adminPasswordInput: $("adminPasswordInput"),
    adminPasswordConfirmInput: $("adminPasswordConfirmInput"),
    saveAdminProfileBtn: $("saveAdminProfileBtn"),
    deviceAccountsMeta: $("deviceAccountsMeta"),
    refreshDeviceAccountsBtn: $("refreshDeviceAccountsBtn"),
    deviceAccountForm: $("deviceAccountForm"),
    deviceAccountModeSelect: $("deviceAccountModeSelect"),
    deviceAccountNameInput: $("deviceAccountNameInput"),
    deviceAccountPhoneInput: $("deviceAccountPhoneInput"),
    deviceAccountEmailInput: $("deviceAccountEmailInput"),
    deviceAccountPasswordInput: $("deviceAccountPasswordInput"),
    saveDeviceAccountBtn: $("saveDeviceAccountBtn"),
    deviceAccountsList: $("deviceAccountsList"),
    adminAlertsMeta: $("adminAlertsMeta"),
    adminUnreadAlertsBadge: $("adminUnreadAlertsBadge"),
    refreshAdminAlertsBtn: $("refreshAdminAlertsBtn"),
    markAllAdminAlertsReadBtn: $("markAllAdminAlertsReadBtn"),
    adminAlertsList: $("adminAlertsList"),
    adminWhatsAppConsentMeta: $("adminWhatsAppConsentMeta"),
    refreshAdminWhatsAppConsentBtn: $("refreshAdminWhatsAppConsentBtn"),
    adminConsentPhoneValue: $("adminConsentPhoneValue"),
    adminConsentWhatsAppNumberValue: $("adminConsentWhatsAppNumberValue"),
    adminConsentUpdatedAtValue: $("adminConsentUpdatedAtValue"),
    adminPushTokensMeta: $("adminPushTokensMeta"),
    adminPushTokensList: $("adminPushTokensList"),
    adminWhatsAppConsentForm: $("adminWhatsAppConsentForm"),
    adminWhatsAppOptInInput: $("adminWhatsAppOptInInput"),
    adminConsentContactInput: $("adminConsentContactInput"),
    adminConsentDataInput: $("adminConsentDataInput"),
    saveAdminWhatsAppConsentBtn: $("saveAdminWhatsAppConsentBtn"),

    accountantAccessCard: $("accountantAccessCard"),
    accountantAccessMeta: $("accountantAccessMeta"),
    saveAccountantAccessBtn: $("saveAccountantAccessBtn"),
    accTabDashboard: $("accTabDashboard"),
    accTabTransactions: $("accTabTransactions"),
    accTabStatements: $("accTabStatements"),
    accTabFunds: $("accTabFunds"),
    accTabQr: $("accTabQr"),
    accTabMembers: $("accTabMembers"),

    payfastSetupCard: $("payfastSetupCard"),
    payfastStatusBadge: $("payfastStatusBadge"),
    payfastStatusMeta: $("payfastStatusMeta"),
    openPayfastConnectBtn: $("openPayfastConnectBtn"),
    refreshPayfastStatusBtn: $("refreshPayfastStatusBtn"),
    growthSubscriptionCard: $("growthSubscriptionCard"),
    growthSubscriptionStatusBadge: $("growthSubscriptionStatusBadge"),
    growthSubscriptionMeta: $("growthSubscriptionMeta"),
    growthPlanSelect: $("growthPlanSelect"),
    growthPlanHint: $("growthPlanHint"),
    requestGrowthActivationBtn: $("requestGrowthActivationBtn"),
    cancelGrowthSubscriptionBtn: $("cancelGrowthSubscriptionBtn"),
    refreshGrowthSubscriptionBtn: $("refreshGrowthSubscriptionBtn"),

    payfastConnectDialog: $("payfastConnectDialog"),
    payfastConnectError: $("payfastConnectError"),
    payfastMaskText: $("payfastMaskText"),
    payfastMerchantIdInput: $("payfastMerchantIdInput"),
    payfastMerchantKeyInput: $("payfastMerchantKeyInput"),
    payfastPassphraseInput: $("payfastPassphraseInput"),
    payfastModalCloseBtn: $("payfastModalCloseBtn"),
    payfastDisconnectBtn: $("payfastDisconnectBtn"),
    payfastConnectSubmitBtn: $("payfastConnectSubmitBtn"),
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
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function formatMoney(value) {
    const n = Number(value || 0);
    if (!Number.isFinite(n)) return "R 0.00";
    return `R ${n.toFixed(2)}`;
  }

  function createTransactionFundNode(tx) {
    const fundName = tx?.fundName || tx?.fundCode || "-";
    const source = String(tx?.paymentSource || "").toUpperCase();
    const note = source === "EVENT_TICKET" ? "Event ticket" : (tx?.fundCode && tx?.fundCode !== fundName ? String(tx.fundCode) : "");
    if (!note) return document.createTextNode(String(fundName));
    const wrapper = document.createElement("div");
    wrapper.className = "transaction-fund-cell";
    const main = document.createElement("div");
    main.className = "transaction-fund-main";
    main.textContent = String(fundName);
    const meta = document.createElement("div");
    meta.className = "transaction-fund-meta";
    meta.textContent = String(note);
    wrapper.append(main, meta);
    return wrapper;
  }

  function formatMoneyFromCents(value) {
    const cents = Number(value || 0);
    if (!Number.isFinite(cents)) return "R 0.00";
    return formatMoney(cents / 100);
  }

  function formatCount(value) {
    const n = Number(value || 0);
    if (!Number.isFinite(n)) return "0";
    return new Intl.NumberFormat("en-ZA").format(Math.round(n));
  }

  function formatDate(value) {
    if (!value) return "-";
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return String(value);
    return d.toLocaleString();
  }

  function formatDateOnly(value) {
    if (!value) return "-";
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return String(value);
    return d.toLocaleDateString(undefined, { year: "numeric", month: "short", day: "numeric" });
  }

  function formatDateShort(value) {
    if (!value) return "-";
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return "-";
    return d.toLocaleDateString(undefined, { month: "short", day: "numeric" });
  }

  function toDateInputValue(value) {
    if (!value) return "";
    const direct = String(value).trim();
    if (/^\d{4}-\d{2}-\d{2}$/.test(direct)) return direct;
    const parsed = new Date(direct);
    if (Number.isNaN(parsed.getTime())) return "";
    return parsed.toISOString().slice(0, 10);
  }

  function weekStartFromIsoDate(value) {
    const iso = toDateInputValue(value);
    if (!iso) return "";
    const parsed = new Date(`${iso}T00:00:00.000Z`);
    if (Number.isNaN(parsed.getTime())) return "";
    parsed.setUTCDate(parsed.getUTCDate() - parsed.getUTCDay());
    return parsed.toISOString().slice(0, 10);
  }

  function toDateTimeLocalValue(value) {
    if (!value) return "";
    const parsed = new Date(String(value));
    if (Number.isNaN(parsed.getTime())) return "";
    const tzOffsetMs = parsed.getTimezoneOffset() * 60000;
    return new Date(parsed.getTime() - tzOffsetMs).toISOString().slice(0, 16);
  }

  function toTimeInputValue(value) {
    if (!value) return "";
    const direct = String(value).trim();
    if (/^\d{2}:\d{2}$/.test(direct)) return direct;
    if (/^\d{2}:\d{2}:\d{2}$/.test(direct)) return direct.slice(0, 5);
    const match = direct.match(/[T\s](\d{2}:\d{2})(?::\d{2})?/);
    if (match?.[1]) return match[1];
    const parsed = new Date(direct);
    if (Number.isNaN(parsed.getTime())) return "";
    return `${String(parsed.getHours()).padStart(2, "0")}:${String(parsed.getMinutes()).padStart(2, "0")}`;
  }

  function buildIsoDateTime(dateValue, timeValue, fallbackTime = "09:00") {
    const dateText = toDateInputValue(dateValue);
    if (!dateText) return "";
    const timeText = toTimeInputValue(timeValue) || fallbackTime;
    return `${dateText}T${timeText}:00`;
  }

  function daysRemaining(value) {
    if (!value) return null;
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return null;
    return Math.ceil((d.getTime() - Date.now()) / 86400000);
  }

  function formatPercentChange(value) {
    const n = Number(value || 0);
    if (!Number.isFinite(n)) return "n/a";
    return `${n >= 0 ? "+" : ""}${n.toFixed(1)}%`;
  }

  function labelizeToken(value, fallback = "Unknown") {
    const text = String(value || "").trim();
    if (!text) return fallback;
    return text
      .toLowerCase()
      .split(/[_\s-]+/)
      .filter(Boolean)
      .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
      .join(" ");
  }

  function parsePromptDateToIsoDateTime(value) {
    const text = String(value || "").trim();
    if (!text) return null;
    if (/^\d{4}-\d{2}-\d{2}$/.test(text)) return `${text}T09:00:00`;
    if (/^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}$/.test(text)) return text.replace(" ", "T") + ":00";
    return "";
  }

  function formatContactLine(...values) {
    return values
      .map((value) => String(value || "").trim())
      .filter(Boolean)
      .join(" | ");
  }

  function createInitialAdminWhatsAppConsentState() {
    return {
      memberId: "",
      churchId: "",
      phone: "",
      whatsappNumber: "",
      whatsappOptIn: false,
      consentAt: null,
      consentSource: null,
      consentUpdatedAt: null,
      consentContact: false,
      consentData: false,
      profileConsentUpdatedAt: null,
    };
  }

  async function safeWorkspaceRequest(read, fallback) {
    try {
      return await read();
    } catch (err) {
      const statusCode = Number(err?.status || 0);
      if (statusCode === 403 || statusCode === 404 || statusCode === 429 || statusCode === 503) {
        return Object.assign({}, fallback || {}, {
          unavailable: true,
          error: err?.message || "Unavailable right now.",
        });
      }
      throw err;
    }
  }

  async function safeAdminNotificationsRequest(read, fallback) {
    try {
      return await read();
    } catch (err) {
      const statusCode = Number(err?.status || 0);
      if (statusCode === 404 || statusCode === 503) {
        return Object.assign({}, fallback || {}, {
          unavailable: true,
          error: err?.message || "Unavailable right now.",
        });
      }
      throw err;
    }
  }

  async function safeOptionalCapabilityAction(read, fallbackMessage) {
    try {
      return await read();
    } catch (err) {
      const statusCode = Number(err?.status || 0);
      if (statusCode === 404 || statusCode === 503) {
        return {
          unavailable: true,
          error: err?.message || fallbackMessage || "Unavailable right now.",
        };
      }
      throw err;
    }
  }

  async function safeFinanceParityRequest(read, fallback) {
    try {
      return await read();
    } catch (err) {
      const statusCode = Number(err?.status || 0);
      if ([400, 403, 404, 429, 503].includes(statusCode)) {
        return Object.assign({}, fallback || {}, {
          unavailable: true,
          error: err?.message || "Unavailable right now.",
        });
      }
      throw err;
    }
  }

  function operationsChildrenUnavailableMessage() {
    return "Children's Church household profiles are unavailable on this deploy right now. Check-ins still work.";
  }

  function memberDetailUnavailableMessage(rawMessage, fallbackMessage) {
    const fallback = String(fallbackMessage || "Full member detail is unavailable right now.").trim();
    const message = String(rawMessage || "").trim();
    if (!message) return fallback;
    if (/^HTTP\s*404\b/i.test(message)) return fallback;
    if (/^HTTP\s*403\b/i.test(message)) return "Full member detail is not available in this role.";
    if (/^HTTP\s*429\b/i.test(message) || /^HTTP\s*503\b/i.test(message)) return "Full member detail is unavailable right now.";
    return message;
  }

  function memberRecordSearchTerm(row) {
    return String(
      row?.memberId ||
        row?.fullName ||
        row?.personName ||
        row?.phone ||
        row?.memberPhone ||
        row?.email ||
        row?.memberEmail ||
        ""
    ).trim();
  }

  function buildMemberRecordFromProfileRow(row, profileRow) {
    const member = {
      memberPk: profileRow?.memberPk || row?.memberPk || row?.member_pk || row?.id || null,
      churchId: profileRow?.churchId || row?.churchId || null,
      memberId: profileRow?.memberId || row?.memberId || row?.member_id || null,
      fullName: profileRow?.fullName || row?.fullName || row?.personName || null,
      phone: profileRow?.phone || row?.phone || row?.memberPhone || null,
      email: profileRow?.email || row?.email || row?.memberEmail || null,
      role: String(profileRow?.role || row?.role || "member").trim().toLowerCase(),
      dateOfBirth: profileRow?.dateOfBirth || row?.dateOfBirth || row?.date_of_birth || null,
      createdAt: profileRow?.memberCreatedAt || profileRow?.createdAt || row?.createdAt || row?.created_at || null,
      updatedAt: profileRow?.updatedAt || row?.updatedAt || row?.updated_at || null,
    };
    const profile = {
      profilePhotoDataUrl: profileRow?.profilePhotoDataUrl || null,
      householdName: profileRow?.householdName || null,
      householdRole: profileRow?.householdRole || null,
      addressLine1: profileRow?.addressLine1 || null,
      addressLine2: profileRow?.addressLine2 || null,
      suburb: profileRow?.suburb || null,
      city: profileRow?.city || null,
      province: profileRow?.province || null,
      postalCode: profileRow?.postalCode || null,
      country: profileRow?.country || null,
      alternatePhone: profileRow?.alternatePhone || null,
      whatsappNumber: profileRow?.whatsappNumber || null,
      occupation: profileRow?.occupation || null,
      emergencyContactName: profileRow?.emergencyContactName || null,
      emergencyContactPhone: profileRow?.emergencyContactPhone || null,
      emergencyContactRelation: profileRow?.emergencyContactRelation || null,
      ministryTags: Array.isArray(profileRow?.ministryTags) ? profileRow.ministryTags : [],
      joinDate: profileRow?.joinDate || null,
      consentData: profileRow?.consentData === true,
      consentContact: profileRow?.consentContact === true,
      consentUpdatedAt: profileRow?.consentUpdatedAt || null,
      baptismStatus: profileRow?.baptismStatus || "UNKNOWN",
      notes: profileRow?.notes || null,
      childrenCount: Number(profileRow?.childrenCount || 0),
    };
    return {
      record: {
        member,
        profile,
        family: { children: [], relationships: [] },
        followups: [],
        attendance: [],
        volunteerTerms: [],
        giving: {
          summary: {
            totalAmount: 0,
            transactionCount: 0,
            lastGiftAt: null,
          },
        },
        availability: {
          profile: true,
          family: false,
          followups: false,
          attendance: false,
          giving: false,
          roles: false,
        },
      },
      fallback: true,
    };
  }

  async function loadMemberRecordDetail(rowLike) {
    const cacheKey = String(
      rowLike?.memberPk || rowLike?.member_pk || rowLike?.id || rowLike?.memberId || ""
    ).trim();
    if (!cacheKey) {
      return { record: null, unavailable: true, error: "Full registered detail is unavailable right now." };
    }

    const primary = await safeWorkspaceRequest(
      () => apiRequest(`/api/admin/people/${encodeURIComponent(cacheKey)}/record`),
      { record: null }
    );
    if (!primary?.unavailable && primary?.record) {
      return primary;
    }

    const search = memberRecordSearchTerm(rowLike);
    const fallback = await safeWorkspaceRequest(
      () => apiRequest(`/api/admin/church-life/member-profiles${buildQuery({ search, limit: search ? 40 : 120, offset: 0 })}`),
      { profiles: [] }
    );
    if (!fallback?.unavailable && Array.isArray(fallback?.profiles)) {
      const matchedProfile =
        fallback.profiles.find((profile) => String(profile?.memberPk || "").trim() === cacheKey) ||
        fallback.profiles.find((profile) => {
          const memberId = String(rowLike?.memberId || "").trim();
          return memberId && String(profile?.memberId || "").trim() === memberId;
        }) ||
        null;
      if (matchedProfile) {
        return buildMemberRecordFromProfileRow(rowLike, matchedProfile);
      }
    }

    if (
      rowLike?.householdName ||
      rowLike?.addressLine1 ||
      rowLike?.suburb ||
      rowLike?.city ||
      rowLike?.whatsappNumber ||
      rowLike?.emergencyContactName ||
      rowLike?.occupation ||
      rowLike?.baptismStatus
    ) {
      return buildMemberRecordFromProfileRow(rowLike, rowLike);
    }

    return primary;
  }

  function isChildrenHouseholdIncludeAllRequest(params = {}) {
    const parentRef = String(params?.parentRef || "").trim();
    const includeAllValue = String(params?.includeAll || "").trim().toLowerCase();
    return includeAllValue === "true" || includeAllValue === "1" || includeAllValue === "yes" || !parentRef;
  }

  function isChildrenHouseholdParentRequiredError(err) {
    const statusCode = Number(err?.status || 0);
    const message = String(err?.message || "");
    if (statusCode !== 400) return false;
    return /parent(?:\s+phone|\s+email|\s+member\s+id|\s*ref)?.*required/i.test(message);
  }

  async function requestAdminChildrenHousehold(params = {}, fallback = {}) {
    if (state.operationsChildrenHouseholdRouteMode === "unavailable") {
      return Object.assign({}, fallback || {}, {
        unavailable: true,
        error: operationsChildrenUnavailableMessage(),
      });
    }

    const query = buildQuery(params || {});
    const primaryPath = "/api/admin/church-life/children-household" + query;
    const legacyPath = "/api/admin/church-life/household/children" + query;
    const preferredMode = state.operationsChildrenHouseholdRouteMode;
    const includeAllRequest = isChildrenHouseholdIncludeAllRequest(params);

    return safeWorkspaceRequest(async () => {
      const tryLegacy = async (sourceError) => {
        try {
          const data = await apiRequest(legacyPath);
          state.operationsChildrenHouseholdRouteMode = "legacy";
          return data;
        } catch (legacyErr) {
          const legacyStatus = Number(legacyErr?.status || 0);
          if (
            legacyStatus === 404 ||
            legacyStatus === 405 ||
            legacyStatus === 503 ||
            (includeAllRequest && isChildrenHouseholdParentRequiredError(legacyErr))
          ) {
            state.operationsChildrenHouseholdRouteMode = "unavailable";
            const unavailableErr = new Error(operationsChildrenUnavailableMessage());
            unavailableErr.status = 503;
            throw unavailableErr;
          }
          throw legacyErr;
        }
      };

      if (preferredMode === "legacy") {
        return tryLegacy();
      }

      try {
        const data = await apiRequest(primaryPath);
        state.operationsChildrenHouseholdRouteMode = "primary";
        return data;
      } catch (err) {
        const statusCode = Number(err?.status || 0);
        if (
          statusCode === 404 ||
          statusCode === 405 ||
          statusCode === 503 ||
          (includeAllRequest && isChildrenHouseholdParentRequiredError(err))
        ) {
          return tryLegacy(err);
        }
        throw err;
      }
    }, fallback);
  }

  function createAdminChildrenHouseholdFallback(overrides = {}) {
    const base = overrides && typeof overrides === "object" ? overrides : {};
    const meta = base.meta && typeof base.meta === "object" ? base.meta : {};
    return Object.assign(
      {
        parent: null,
        children: [],
        meta: { sourceBreakdown: {} },
      },
      base,
      {
        meta: Object.assign({ sourceBreakdown: {} }, meta),
      }
    );
  }

  async function loadAdminChildrenHouseholdData(params = {}, fallbackOverrides = {}) {
    const fallback = createAdminChildrenHouseholdFallback(fallbackOverrides);
    const data = await requestAdminChildrenHousehold(params, fallback);
    return Object.assign({}, fallback, data || {}, {
      parent: data?.parent || null,
      children: Array.isArray(data?.children) ? data.children : [],
      meta: Object.assign({ sourceBreakdown: {} }, data?.meta || {}),
    });
  }

  function selectOperationsGroup(groupId, { refresh = false } = {}) {
    state.operationsGroupId = String(groupId || "").trim();
    if (state.currentTab !== "operations" || normalizeChurchLifeView(state.operationsView) !== "followups" || !state.token) return;
    loadOperationsWorkspace({ view: "followups", force: refresh }).catch((err) => {
      handlePortalLoadError(err, "Could not load groups.");
    });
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

  function formatMethodDisplay(row) {
    const provider = String(row?.provider || "").trim().toLowerCase();
    if (!provider) return "-";
    if (provider === "payfast") return "PAYFAST";
    if (provider === "paystack") return "PAYSTACK";
    if (provider === "cash") return "CASH";
    return provider.toUpperCase();
  }

  function displayTransactionProvider(row) {
    const provider = formatMethodDisplay(row);
    if (provider && provider !== "-") return provider;
    return formatChannelDisplay(row);
  }

  function formatChannelDisplay(row) {
    const channel = String(row?.channel || "").trim().toLowerCase();
    if (!channel) return "-";
    return channel.toUpperCase();
  }

  function needsCashApproval(row) {
    const provider = String(row?.provider || "").trim().toLowerCase();
    if (provider !== "cash") return false;
    const verified = !!row?.cashVerifiedByAdmin;
    const status = parseTransactionStatus(row);
    return !verified && (status === "PREPARED" || status === "RECORDED");
  }

  function createTransactionActionsNode(row) {
    const paymentIntentId = row?.paymentIntentId || row?.payment_intent_id || "";
    if (!paymentIntentId || !needsCashApproval(row)) {
      const span = document.createElement("span");
      span.className = "muted";
      span.textContent = "-";
      return span;
    }

    const wrap = document.createElement("div");
    wrap.className = "actions-cell";
    const confirmBtn = document.createElement("button");
    confirmBtn.className = "btn primary";
    confirmBtn.type = "button";
    confirmBtn.dataset.action = "cash-confirm";
    confirmBtn.dataset.id = String(paymentIntentId);
    confirmBtn.textContent = "Confirm cash";
    const rejectBtn = document.createElement("button");
    rejectBtn.className = "btn danger";
    rejectBtn.type = "button";
    rejectBtn.dataset.action = "cash-reject";
    rejectBtn.dataset.id = String(paymentIntentId);
    rejectBtn.textContent = "Reject";
    wrap.append(confirmBtn, rejectBtn);
    return wrap;
  }

  function buildQuery(params) {
    const sp = new URLSearchParams();
    Object.keys(params || {}).forEach((k) => {
      const v = params[k];
      if (v === null || typeof v === "undefined" || v === "") return;
      sp.set(k, String(v));
    });
    const qs = sp.toString();
    return qs ? `?${qs}` : "";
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

  function showAuth(show) {
    el.authView.classList.toggle("hidden", !show);
    el.appView.classList.toggle("hidden", show);
    if (show) {
      setSidebarOpen(false);
      setAuthStep(null);
      showAuthStatus("");
    }
  }

  function setAuthStep(twoFactorPayload = null) {
    const challengeId = String(twoFactorPayload?.challengeId || "").trim();
    const active = !!challengeId;
    state.authTwoFactor = active
      ? {
          challengeId,
          emailMasked: String(twoFactorPayload?.emailMasked || "").trim(),
        }
      : null;

    if (el.credentialFields) el.credentialFields.classList.toggle("hidden", active);
    if (el.twoFactorFields) el.twoFactorFields.classList.toggle("hidden", !active);
    if (el.identifierInput) el.identifierInput.required = !active;
    if (el.passwordInput) el.passwordInput.required = !active;
    if (el.twoFactorCodeInput) {
      el.twoFactorCodeInput.required = active;
      if (!active) el.twoFactorCodeInput.value = "";
    }
    if (el.twoFactorHint) {
      const masked = state.authTwoFactor?.emailMasked || "your email";
      el.twoFactorHint.textContent = active
        ? `Enter the 6-digit sign-in code sent to ${masked}.`
        : "Enter the 6-digit sign-in code.";
    }
    if (el.loginBtn) {
      el.loginBtn.textContent = active ? "Verify code" : "Sign in";
    }
    if (active && el.twoFactorCodeInput) {
      window.setTimeout(() => el.twoFactorCodeInput.focus(), 0);
    }
  }

  function setBusy(button, busy, busyLabel, idleLabel) {
    if (!button) return;
    button.disabled = !!busy;
    if (busyLabel && idleLabel) {
      button.textContent = busy ? busyLabel : idleLabel;
    }
  }

  function setToken(token) {
    state.token = token || "";
    if (state.token) {
      window.localStorage.setItem(TOKEN_KEY, state.token);
    } else {
      window.localStorage.removeItem(TOKEN_KEY);
    }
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
      void onLogout({ silent: true, reason: "You were logged out after 15 minutes of inactivity." });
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
        }).then((keep) => {
          if (keep) {
            onUserActivity();
            return;
          }
          void onLogout({ silent: true, reason: "You were logged out after 15 minutes of inactivity." });
        });
      }, warningDelay);
    }

    inactivityTimerId = window.setTimeout(() => {
      void onLogout({ silent: true, reason: "You were logged out after 15 minutes of inactivity." });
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
      applyTheme("light");
      return;
    }
    if (!state.token) return;
    if (event.key === TOKEN_KEY && !event.newValue) {
      void onLogout({ silent: true, reason: "You were signed out in another tab." });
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
      void onLogout({ silent: true, reason: "You were logged out after 15 minutes of inactivity." });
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
        void onLogout({ silent: true, reason: "You were logged out after 15 minutes of inactivity." });
      }
    }, 5000);
  }

  function toast(message, type = "info", timeout = 3200) {
    if (!message) return;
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

  function showInlineStatus(message, kind = "info") {
    if (!message) {
      el.statusInline.className = "status-inline hidden";
      el.statusInline.textContent = "";
      return;
    }
    el.statusInline.className = `status-inline ${kind}`;
    el.statusInline.textContent = message;
  }

  function showAuthError(message) {
    if (!message) {
      el.authError.classList.add("hidden");
      el.authError.textContent = "";
      return;
    }
    el.authError.classList.remove("hidden");
    el.authError.textContent = message;
  }

  function showAuthStatus(message) {
    if (!el.authStatus) return;
    if (!message) {
      el.authStatus.classList.add("hidden");
      el.authStatus.textContent = "";
      return;
    }
    el.authStatus.classList.remove("hidden");
    el.authStatus.textContent = message;
  }

  function debounce(fn, wait = 300) {
    let timer = 0;
    return (...args) => {
      window.clearTimeout(timer);
      timer = window.setTimeout(() => fn(...args), wait);
    };
  }

  function normalizeThemePreference(theme) {
    return "light";
  }

  function systemTheme() {
    return "light";
  }

  function resolveTheme(themePreference) {
    return "light";
  }

  function currentThemePreference() {
    return "light";
  }

  function renderThemeToggleLabel(preference, resolvedTheme) {
    if (!el.themeToggleBtn) return;
    el.themeToggleBtn.classList.add("hidden");
    el.themeToggleBtn.setAttribute("hidden", "");
  }

  function applyTheme(themePreference) {
    const preference = "light";
    const resolvedTheme = "light";
    document.documentElement.setAttribute("data-theme", resolvedTheme);
    window.localStorage.setItem(THEME_KEY, preference);
    renderThemeToggleLabel(preference, resolvedTheme);
  }

  function startSystemThemeSync() {
    applyTheme("light");
  }

  function currentTheme() {
    return "light";
  }

  function setSidebarOpen(open) {
    state.sidebarOpen = !!open;
    if (state.sidebarOpen) {
      el.appView.classList.add("sidebar-open");
    } else {
      el.appView.classList.remove("sidebar-open");
    }
    if (el.sidebarToggleBtn) {
      el.sidebarToggleBtn.setAttribute("aria-expanded", state.sidebarOpen ? "true" : "false");
    }
  }

  function installBrandLogoFallback() {
    const logos = Array.from(document.querySelectorAll("img[data-logo]"));
    logos.forEach((img) => {
      const wantsMark =
        img.classList.contains("loading-logo-mark") ||
        img.classList.contains("sidebar-brand-mark");
      const prefersDarkWordmark =
        img.classList.contains("sidebar-wordmark-image") ||
        img.classList.contains("topbar-logo") ||
        img.classList.contains("auth-logo-lockup") ||
        img.classList.contains("powered-logo");
      const preferredWordmark = prefersDarkWordmark
        ? "/assets/brand/churpay-brandheader.png?v=20260510header2"
        : "/assets/brand/churpay-brandheader-light.png?v=20260510header1";
      const sources = [
        img.getAttribute("src"),
        wantsMark ? "/assets/brand/churpay-mark.png?v=20260509finalpng1" : preferredWordmark,
        wantsMark ? "/assets/brand/churpay-mark.png?v=20260509finalpng1" : "/assets/brand/churpay-logo-light.png?v=20260509finalpng1",
        wantsMark ? "/assets/brand/churpay-mark.png?v=20260509finalpng1" : "/assets/brand/churpay-logo.png?v=20260509finalpng1",
        "/assets/brand/churpay-mark.png?v=20260509finalpng1",
        "/favicon.png?v=20260510transparentfavicon1",
      ].filter(Boolean);
      const uniqueSources = Array.from(new Set(sources));
      img.dataset.logoSources = JSON.stringify(uniqueSources);
      img.dataset.logoSourceIndex = "0";

      img.addEventListener("error", () => {
        const list = JSON.parse(img.dataset.logoSources || "[]");
        const current = Number(img.dataset.logoSourceIndex || "0");
        const next = current + 1;
        if (next < list.length) {
          img.dataset.logoSourceIndex = String(next);
          img.src = list[next];
          return;
        }
        img.style.visibility = "hidden";
      });
    });
  }

  function parseTransactionStatus(tx) {
    if (tx && typeof tx.status === "string" && tx.status) {
      return tx.status.toUpperCase();
    }
    if (tx && tx.provider) {
      if (["payfast", "manual", "simulated"].includes(String(tx.provider).toLowerCase())) return "PAID";
    }
    return "PAID";
  }

  function isVisibleFinanceTransactionStatus(status) {
    return ["PAID", "CONFIRMED", "RECORDED", "PREPARED"].includes(String(status || "").toUpperCase());
  }

  function statusBadgeClass(status) {
    const s = String(status || "").toLowerCase();
    if (["paid", "complete", "confirmed"].includes(s)) return "paid";
    if (["pending", "prepared", "recorded"].includes(s)) return "pending";
    if (["failed", "cancelled", "rejected"].includes(s)) return "failed";
    return "failed";
  }

  function isStaffRole(role) {
    const r = String(role || "").toLowerCase();
    return [
      "admin",
      "super",
      "accountant",
      "finance",
      "pastor",
      "volunteer",
      "usher",
      "teacher",
      "prayer_team_lead",
    ].includes(r);
  }

  function isChurchAdminRole(role) {
    const r = String(role || "").toLowerCase();
    return r === "admin" || r === "super";
  }

  function ensureAdminProfile(profile) {
    if (!profile) throw new Error("Profile missing");
    if (!isStaffRole(profile.role)) {
      throw new Error("Staff role required to access portal");
    }
  }

  function normalizeAllowedTabs(tabs) {
    const list = Array.isArray(tabs) ? tabs : [];
    const seen = new Set();
    const out = [];
    list.forEach((raw) => {
      const key = String(raw || "").trim().toLowerCase();
      if (!key) return;
      if (!ADMIN_PORTAL_TABS.includes(key)) return;
      if (seen.has(key)) return;
      seen.add(key);
      out.push(key);
    });
    return out;
  }

  function setAllowedTabs(tabs) {
    const normalized = normalizeAllowedTabs(tabs);
    state.allowedTabs = normalized.length ? normalized : ADMIN_PORTAL_TABS.slice();
  }

  function canUseFinanceWorkspace() {
    if (!state.allowedTabs || !state.allowedTabs.length) return true;
    return ["growth", "transactions", "statements", "funds", "qr"].some((tab) => state.allowedTabs.includes(tab));
  }

  function canUseChurchLifeWorkspace() {
    if (isChurchAdminRole(state.profile?.role)) return true;
    if (!state.allowedTabs || !state.allowedTabs.length) return true;
    return state.allowedTabs.includes("operations") || state.allowedTabs.includes("communications");
  }

  function firstAllowedTab() {
    const preferred = ["dashboard", "finance", "members", "operations", "settings"];
    const match = preferred.find((tab) => isTabAllowed(tab));
    return match || (state.allowedTabs && state.allowedTabs[0]) || "dashboard";
  }

  function isTabAllowed(tabName) {
    const key = String(tabName || "").trim().toLowerCase();
    if (!key) return false;
    if (!state.allowedTabs || !state.allowedTabs.length) return true;
    if (key === "finance") return canUseFinanceWorkspace();
    if (key === "operations" || key === "communications") return canUseChurchLifeWorkspace();
    return state.allowedTabs.includes(key);
  }

  function applyTabVisibility() {
    $$(".nav-link[data-tab]").forEach((btn) => {
      const tab = String(btn.getAttribute("data-tab") || "").trim().toLowerCase();
      const visible = !tab || isTabAllowed(tab);
      btn.classList.toggle("hidden", !visible);
    });

    const desired = isTabAllowed(state.currentTab) ? state.currentTab : firstAllowedTab();
    switchTab(desired, false);
  }

  function pathToTab(pathname) {
    const path = String(pathname || "/admin/").replace(/\/+$/, "") || "/admin";
    if (path === "/admin" || path === "/admin/home") return "dashboard";
    if (path === "/admin/finance/giving-analytics") return "finance";
    if (path === "/admin/finance") return "transactions";
    if (path === "/admin/finance/statements") return "statements";
    if (path === "/admin/finance/funds") return "funds";
    if (path === "/admin/finance/qr") return "qr";
    if (path === "/admin/people") return "members";
    if (path === "/admin/church-life") return "operations";
    if (path === "/admin/comms") return "communications";
    if (path === "/admin/setup") return "settings";
    return "dashboard";
  }

  async function apiRequest(path, options = {}) {
    const headers = Object.assign({}, options.headers || {});
    const wasAuthenticated = !!state.token;
    if (state.token) headers.Authorization = `Bearer ${state.token}`;

    let body;
    if (typeof options.body !== "undefined") {
      headers["Content-Type"] = "application/json";
      body = JSON.stringify(options.body);
    }

    const res = await fetch(path, {
      method: options.method || "GET",
      headers,
      body,
    });

    const text = await res.text();
    if (options.raw) {
      if (!res.ok) {
        throw new Error(`HTTP ${res.status}`);
      }
      return text;
    }

    const json = parseJsonSafe(text);
    if (!res.ok) {
      const msg = (json && (json.error || json.message)) || `HTTP ${res.status}`;
      const err = new Error(msg);
      err.status = res.status;
      err.payload = json || text;
      // Auto-logout when the server says the request is unauthenticated
      // and we believed we were logged in. Covers token expiry, cleared
      // sessions, or any scenario where the auth header was missing.
      if (res.status === 401 && wasAuthenticated) {
        void onLogout({ silent: true, reason: "Session expired. Please sign in again." });
      }
      throw err;
    }

    return json;
  }

  async function confirmAction({ title, body, okLabel = "Confirm" }) {
    const blockingDialogOpen =
      !!el.confirmDialog &&
      !el.confirmDialog.open &&
      !!Array.from(document.querySelectorAll("dialog[open]")).find((node) => node !== el.confirmDialog);
    if (!el.confirmDialog || typeof el.confirmDialog.showModal !== "function" || blockingDialogOpen) {
      return window.confirm(body || title || "Are you sure?");
    }

    return new Promise((resolve) => {
      el.confirmTitle.textContent = title || "Confirm action";
      el.confirmBody.textContent = body || "Are you sure?";
      el.confirmOkBtn.textContent = okLabel;

      const onClose = () => {
        const result = el.confirmDialog.returnValue === "ok";
        el.confirmDialog.removeEventListener("close", onClose);
        resolve(result);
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
    okVariant = "primary", // "primary" | "danger"
    inputType = "text",
    multiline = null,
  }) {
    const blockingDialogOpen =
      !!el.promptDialog &&
      !el.promptDialog.open &&
      !!Array.from(document.querySelectorAll("dialog[open]")).find((node) => node !== el.promptDialog);
    if (!el.promptDialog || typeof el.promptDialog.showModal !== "function" || blockingDialogOpen) {
      const typed = window.prompt(body || title || "Enter value", value);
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

  function parseCsvLine(line, delimiter = ",") {
    const cells = [];
    let current = "";
    let inQuotes = false;
    for (let i = 0; i < line.length; i += 1) {
      const char = line[i];
      const next = line[i + 1];
      if (char === '"') {
        if (inQuotes && next === '"') {
          current += '"';
          i += 1;
          continue;
        }
        inQuotes = !inQuotes;
        continue;
      }
      if (char === delimiter && !inQuotes) {
        cells.push(current);
        current = "";
        continue;
      }
      current += char;
    }
    cells.push(current);
    return cells.map((cell) => String(cell || "").trim());
  }

  function normalizeStatementHeader(value) {
    return String(value || "")
      .trim()
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, " ")
      .trim();
  }

  const STATEMENT_HEADER_ALIASES = {
    date: [
      "date",
      "transaction date",
      "trans date",
      "txn date",
      "posted date",
      "posting date",
      "post date",
      "value date",
      "effective date",
      "entry date",
      "processed date",
      "booking date",
    ],
    description: [
      "description",
      "details",
      "detail",
      "narration",
      "narrative",
      "transaction details",
      "transaction description",
      "statement description",
      "memo",
      "remarks",
      "particulars",
      "beneficiary",
      "merchant",
      "type",
    ],
    reference: [
      "reference",
      "ref",
      "transaction reference",
      "transaction ref",
      "reference number",
      "ref number",
      "transaction id",
      "payment id",
      "id",
      "cheque number",
      "our reference",
      "your reference",
    ],
    debit: [
      "debit",
      "debits",
      "withdrawal",
      "withdrawals",
      "money out",
      "paid out",
      "payment",
      "payments",
      "outflow",
      "debit amount",
      "withdrawal amount",
      "charges",
      "fee",
      "fees",
    ],
    credit: [
      "credit",
      "credits",
      "deposit",
      "deposits",
      "money in",
      "paid in",
      "receipt",
      "receipts",
      "inflow",
      "credit amount",
      "deposit amount",
    ],
    amount: [
      "amount",
      "transaction amount",
      "value",
      "net amount",
      "movement",
      "signed amount",
      "amt",
    ],
    direction: [
      "type",
      "transaction type",
      "entry type",
      "dr cr",
      "debit credit",
      "debit or credit",
      "sign",
      "indicator",
      "direction",
    ],
  };

  const STATEMENT_BALANCE_HEADERS = ["balance", "running balance", "available balance", "closing balance", "ledger balance"];

  function statementHeaderMatches(header, aliases) {
    const normalizedAliases = aliases.map(normalizeStatementHeader).filter(Boolean);
    return normalizedAliases.some((alias) => header === alias || header.includes(alias));
  }

  function findStatementColumnIndex(headers, aliases, { exclude = [] } = {}) {
    const normalizedExcludes = exclude.map(normalizeStatementHeader).filter(Boolean);
    return headers.findIndex((header) => {
      if (!header) return false;
      if (normalizedExcludes.some((label) => header === label || header.includes(label))) return false;
      return statementHeaderMatches(header, aliases);
    });
  }

  function detectCsvDelimiter(line) {
    const candidates = [",", ";", "\t", "|"];
    return candidates
      .map((delimiter) => ({ delimiter, count: parseCsvLine(line, delimiter).length }))
      .sort((a, b) => b.count - a.count)[0]?.delimiter || ",";
  }

  function findStatementHeaderRow(lines) {
    const maxRows = Math.min(lines.length, 30);
    let best = null;
    for (let i = 0; i < maxRows; i += 1) {
      const delimiter = detectCsvDelimiter(lines[i]);
      const headers = parseCsvLine(lines[i], delimiter).map(normalizeStatementHeader);
      const dateIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.date);
      const debitIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.debit, { exclude: STATEMENT_BALANCE_HEADERS });
      const creditIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.credit, { exclude: STATEMENT_BALANCE_HEADERS });
      const amountIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.amount, { exclude: STATEMENT_BALANCE_HEADERS });
      const descriptionIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.description);
      const referenceIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.reference);
      let score = 0;
      if (dateIdx >= 0) score += 4;
      if (debitIdx >= 0 || creditIdx >= 0 || amountIdx >= 0) score += 4;
      if (debitIdx >= 0 && creditIdx >= 0) score += 2;
      if (descriptionIdx >= 0) score += 1;
      if (referenceIdx >= 0) score += 1;
      if (headers.length > 2) score += 1;
      if (!best || score > best.score) best = { index: i, delimiter, headers, score };
    }
    if (!best || best.score < 8) return null;
    return best;
  }

  function parseStatementDate(value) {
    const raw = String(value || "").trim();
    if (!raw) return "";
    if (/^\d{4}-\d{2}-\d{2}$/.test(raw)) return raw;
    let match = raw.match(/^(\d{1,2})[\/\-](\d{1,2})[\/\-](\d{4})$/);
    if (match) {
      const [, day, month, year] = match;
      return `${year}-${String(month).padStart(2, "0")}-${String(day).padStart(2, "0")}`;
    }
    match = raw.match(/^(\d{4})[\/\-](\d{1,2})[\/\-](\d{1,2})$/);
    if (match) {
      const [, year, month, day] = match;
      return `${year}-${String(month).padStart(2, "0")}-${String(day).padStart(2, "0")}`;
    }
    const parsed = new Date(raw);
    if (Number.isNaN(parsed.getTime())) return "";
    return parsed.toISOString().slice(0, 10);
  }

  function parseStatementAmount(value) {
    const raw = String(value || "").trim();
    if (!raw) return 0;
    const negative = /^\(.*\)$/.test(raw) || raw.includes("-") || /\bdr\b/i.test(raw);
    let sanitized = raw.replace(/[()]/g, "").replace(/[^\d.,-]/g, "");
    if (sanitized.includes(",") && !sanitized.includes(".")) {
      const parts = sanitized.split(",");
      const last = parts[parts.length - 1] || "";
      sanitized = last.length === 2 ? `${parts.slice(0, -1).join("")}.${last}` : parts.join("");
    } else {
      sanitized = sanitized.replace(/,/g, "");
    }
    const num = Number(sanitized);
    if (!Number.isFinite(num)) return 0;
    return negative ? -Math.abs(num) : num;
  }

  function resolveStatementDirection(...values) {
    const raw = values.map((value) => String(value || "").trim().toLowerCase()).filter(Boolean).join(" ");
    if (!raw) return "";
    if (/\b(cr|credit|deposit|receipt|receipts|paid in|money in|inflow)\b/.test(raw) || raw.includes("+")) return "credit";
    if (/\b(dr|debit|withdrawal|withdrawals|payment|payments|paid out|money out|outflow|charge|charges|fee|fees)\b/.test(raw) || raw.includes("-") || /^\(.*\)$/.test(raw)) return "debit";
    return "";
  }

  function parseStatementCsv(text) {
    const lines = String(text || "")
      .replace(/\r\n/g, "\n")
      .replace(/\r/g, "\n")
      .split("\n")
      .filter((line) => line.trim());
    if (lines.length < 2) {
      throw new Error("The CSV needs a header row and at least one statement row.");
    }

    const headerRow = findStatementHeaderRow(lines);
    if (!headerRow) {
      throw new Error("We couldn't recognise this statement format. Use a CSV with date plus debit/credit or amount columns.");
    }

    const { headers, delimiter } = headerRow;
    const dateIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.date);
    const descriptionIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.description);
    const referenceIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.reference);
    const debitIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.debit, { exclude: STATEMENT_BALANCE_HEADERS });
    const creditIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.credit, { exclude: STATEMENT_BALANCE_HEADERS });
    const amountIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.amount, { exclude: STATEMENT_BALANCE_HEADERS });
    const directionIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.direction);

    if (dateIdx < 0 || (debitIdx < 0 && creditIdx < 0 && amountIdx < 0)) {
      throw new Error("We couldn't recognise this statement format. Use a CSV with date plus debit/credit or amount columns.");
    }

    const rows = [];
    for (let i = headerRow.index + 1; i < lines.length; i += 1) {
      const cols = parseCsvLine(lines[i], delimiter);
      const date = parseStatementDate(cols[dateIdx]);
      if (!date) continue;
      const description = descriptionIdx >= 0 ? String(cols[descriptionIdx] || "").trim() : "";
      const reference = referenceIdx >= 0 ? String(cols[referenceIdx] || "").trim() : "";
      const debit = debitIdx >= 0 ? Math.abs(parseStatementAmount(cols[debitIdx])) : 0;
      const credit = creditIdx >= 0 ? Math.abs(parseStatementAmount(cols[creditIdx])) : 0;
      let incomeAmount = 0;
      let expenseAmount = 0;

      if (credit > 0 || debit > 0) {
        incomeAmount = credit;
        expenseAmount = debit;
      } else if (amountIdx >= 0) {
        const amount = parseStatementAmount(cols[amountIdx]);
        const direction = resolveStatementDirection(cols[directionIdx], cols[amountIdx]);
        if (direction === "credit") incomeAmount = Math.abs(amount);
        else if (direction === "debit") expenseAmount = Math.abs(amount);
        else {
          if (amount > 0) incomeAmount = amount;
          if (amount < 0) expenseAmount = Math.abs(amount);
        }
      }

      if (!incomeAmount && !expenseAmount) continue;
      rows.push({
        date,
        description: description || reference,
        reference,
        incomeAmount,
        expenseAmount,
      });
    }

    const incomeTotal = rows.reduce((sum, row) => sum + Number(row.incomeAmount || 0), 0);
    const expenseTotal = rows.reduce((sum, row) => sum + Number(row.expenseAmount || 0), 0);
    return {
      rows,
      incomeCount: rows.filter((row) => Number(row.incomeAmount || 0) > 0).length,
      expenseCount: rows.filter((row) => Number(row.expenseAmount || 0) > 0).length,
      incomeTotal,
      expenseTotal,
    };
  }

  async function readFileAsText(file) {
    return new Promise((resolve, reject) => {
      const reader = new FileReader();
      reader.onerror = () => reject(new Error("Could not read the statement file."));
      reader.onload = () => resolve(String(reader.result || ""));
      reader.readAsText(file);
    });
  }

  async function readFileAsDataUrl(file, { label = "file", maxBytes = 2 * 1024 * 1024 } = {}) {
    if (!(file instanceof File) || !file.size) return "";
    if (file.size > maxBytes) {
      throw new Error(`${label} is too large. Use an image smaller than ${Math.round(maxBytes / 1024 / 1024)}MB.`);
    }
    return new Promise((resolve, reject) => {
      const reader = new FileReader();
      reader.onerror = () => reject(new Error(`Could not read ${label}.`));
      reader.onload = () => resolve(String(reader.result || ""));
      reader.readAsDataURL(file);
    });
  }

  function openMemberRecordDialog() {
    const blockingDialogOpen =
      !!el.memberRecordDialog &&
      !el.memberRecordDialog.open &&
      !!Array.from(document.querySelectorAll("dialog[open]")).find((node) => node !== el.memberRecordDialog);
    if (!el.memberRecordDialog || blockingDialogOpen) {
      return false;
    }
    if (typeof el.memberRecordDialog.showModal !== "function") {
      el.memberRecordDialog.setAttribute("open", "open");
      return true;
    }
    if (!el.memberRecordDialog.open) {
      el.memberRecordDialog.showModal();
    }
    return true;
  }

  function closeMemberRecordDialog() {
    if (!el.memberRecordDialog || !el.memberRecordDialog.open) return;
    if (typeof el.memberRecordDialog.close === "function") {
      el.memberRecordDialog.close();
      return;
    }
    el.memberRecordDialog.removeAttribute("open");
  }

  function openOperationsServiceDialog() {
    const blockingDialogOpen =
      !!el.operationsServiceDialog &&
      !el.operationsServiceDialog.open &&
      !!Array.from(document.querySelectorAll("dialog[open]")).find((node) => node !== el.operationsServiceDialog);
    if (!el.operationsServiceDialog || blockingDialogOpen) {
      return false;
    }
    if (typeof el.operationsServiceDialog.showModal !== "function") {
      el.operationsServiceDialog.setAttribute("open", "open");
      return true;
    }
    if (!el.operationsServiceDialog.open) {
      el.operationsServiceDialog.showModal();
    }
    return true;
  }

  function closeOperationsServiceDialog() {
    if (!el.operationsServiceDialog || !el.operationsServiceDialog.open) return;
    if (typeof el.operationsServiceDialog.close === "function") {
      el.operationsServiceDialog.close();
      return;
    }
    el.operationsServiceDialog.removeAttribute("open");
  }

  function openOperationsEventDialog() {
    const blockingDialogOpen =
      !!el.operationsEventDialog &&
      !el.operationsEventDialog.open &&
      !!Array.from(document.querySelectorAll("dialog[open]")).find((node) => node !== el.operationsEventDialog);
    if (!el.operationsEventDialog || blockingDialogOpen) {
      return false;
    }
    if (typeof el.operationsEventDialog.showModal !== "function") {
      el.operationsEventDialog.setAttribute("open", "open");
      return true;
    }
    if (!el.operationsEventDialog.open) {
      el.operationsEventDialog.showModal();
    }
    return true;
  }

  function closeOperationsEventDialog() {
    if (!el.operationsEventDialog || !el.operationsEventDialog.open) return;
    if (typeof el.operationsEventDialog.close === "function") {
      el.operationsEventDialog.close();
      return;
    }
    el.operationsEventDialog.removeAttribute("open");
  }

  function openOperationsChildrenDialog() {
    const blockingDialogOpen =
      !!el.operationsChildrenDialog &&
      !el.operationsChildrenDialog.open &&
      !!Array.from(document.querySelectorAll("dialog[open]")).find((node) => node !== el.operationsChildrenDialog);
    if (!el.operationsChildrenDialog || blockingDialogOpen) {
      return false;
    }
    if (typeof el.operationsChildrenDialog.showModal !== "function") {
      el.operationsChildrenDialog.setAttribute("open", "open");
      return true;
    }
    if (!el.operationsChildrenDialog.open) {
      el.operationsChildrenDialog.showModal();
    }
    return true;
  }

  function closeOperationsChildrenDialog() {
    if (!el.operationsChildrenDialog || !el.operationsChildrenDialog.open) return;
    if (typeof el.operationsChildrenDialog.close === "function") {
      el.operationsChildrenDialog.close();
      return;
    }
    el.operationsChildrenDialog.removeAttribute("open");
  }

  function openOperationsGroupDialog() {
    const blockingDialogOpen =
      !!el.operationsGroupDialog &&
      !el.operationsGroupDialog.open &&
      !!Array.from(document.querySelectorAll("dialog[open]")).find((node) => node !== el.operationsGroupDialog);
    if (!el.operationsGroupDialog || blockingDialogOpen) {
      return false;
    }
    if (typeof el.operationsGroupDialog.showModal !== "function") {
      el.operationsGroupDialog.setAttribute("open", "open");
      return true;
    }
    if (!el.operationsGroupDialog.open) {
      el.operationsGroupDialog.showModal();
    }
    return true;
  }

  function closeOperationsGroupDialog() {
    if (!el.operationsGroupDialog || !el.operationsGroupDialog.open) return;
    if (typeof el.operationsGroupDialog.close === "function") {
      el.operationsGroupDialog.close();
      return;
    }
    el.operationsGroupDialog.removeAttribute("open");
  }

  function renderSkeletonRows(tbody, cols, rows = 4) {
    if (!tbody) return;
    const colsSafe = Math.max(1, Number(cols || 1));
    const rowsSafe = Math.max(1, Number(rows || 1));
    const fragment = document.createDocumentFragment();
    for (let i = 0; i < rowsSafe; i += 1) {
      const tr = document.createElement("tr");
      tr.className = "skeleton-row";
      for (let j = 0; j < colsSafe; j += 1) {
        const td = document.createElement("td");
        td.textContent = "\u00a0";
        tr.appendChild(td);
      }
      fragment.appendChild(tr);
    }
    tbody.replaceChildren(fragment);
  }

  function renderRowsWithFragment(tbody, renderRow) {
    if (!tbody) return;
    const fragment = document.createDocumentFragment();
    if (typeof renderRow === "function") {
      renderRow(fragment);
    } else if (Array.isArray(renderRow)) {
      renderRow.forEach((row) => {
        if (row instanceof Node) {
          fragment.appendChild(row);
        }
      });
    } else if (renderRow instanceof Node) {
      fragment.appendChild(renderRow);
    }
    tbody.replaceChildren(fragment);
  }

  function createTableCell(content, className = "") {
    const td = document.createElement("td");
    if (className) td.className = className;
    if (content instanceof Node) {
      td.appendChild(content);
      return td;
    }
    td.textContent = content == null ? "" : String(content);
    return td;
  }

  function renderEmpty(tbody, cols, message, ctaLabel, ctaId) {
    if (!tbody) return;
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = Number(cols || 1);
    const wrapper = document.createElement("div");
    wrapper.className = "empty-state";
    wrapper.appendChild(document.createTextNode(message || "No records found."));
    if (ctaLabel && ctaId) {
      wrapper.appendChild(document.createTextNode(" "));
      const button = document.createElement("button");
      button.id = ctaId;
      button.className = "btn ghost";
      button.type = "button";
      button.textContent = ctaLabel;
      wrapper.appendChild(button);
    }
    td.appendChild(wrapper);
    tr.appendChild(td);
    tbody.replaceChildren(tr);
  }

  function createInitialOperationsDeskState() {
    return {
      mode: "door",
      doorMode: "member",
      kidsAction: "checkin",
      serviceId: "",
      eventId: "",
      result: null,
      liveData: { service: null, rows: [], summary: {}, unavailable: false, error: "" },
      liveLoading: false,
      eventRows: [],
      eventsUnavailable: false,
      eventsError: "",
      eventsLoading: false,
      kidsRosterRows: [],
      kidsRosterUnavailable: false,
      kidsRosterError: "",
      kidsRosterLoading: false,
      kidsRosterSource: "HOUSEHOLD",
      kidsRosterParentRef: "",
      kidsSelectedChildKey: "",
      kidsCheckIns: [],
      kidsCheckInsUnavailable: false,
      kidsCheckInsError: "",
      kidsCheckInsLoading: false,
      kidsSelectedCheckInId: "",
    };
  }

  function createOperationsChildrenEditorDefaults(overrides = {}) {
    return Object.assign(
      {
        childName: "",
        dateOfBirth: "",
        relationship: "CHILD",
        schoolGrade: "",
        parentName: "",
        parentPhone: "",
        parentEmail: "",
      },
      overrides || {}
    );
  }

  function createInitialOperationsChildrenEditorState() {
    return {
      mode: "idle",
      rowKey: "",
      childId: "",
      parentMemberPk: "",
      selectionKey: "",
      parent: null,
      initialParent: null,
      parentRef: "",
      initialParentRef: "",
      defaults: createOperationsChildrenEditorDefaults(),
      contextRow: null,
    };
  }

  function createInitialOperationsEventEditorState() {
    return {
      posterDataUrl: "",
      posterUploadName: "",
      posterWarning: "",
      posterTooLarge: false,
      publicRegistrationUrl: "",
      eventId: "",
      title: "",
      status: "DRAFT",
      isTicketed: false,
    };
  }

  function normalizeCheckInDeskMode(mode) {
    const key = String(mode || "door").trim().toLowerCase();
    return CHECKIN_DESK_MODES.includes(key) ? key : "door";
  }

  function normalizeCheckInDoorMode(mode) {
    const key = String(mode || "member").trim().toLowerCase();
    return CHECKIN_DOOR_MODES.includes(key) ? key : "member";
  }

  function normalizeCheckInKidsAction(actionName) {
    const key = String(actionName || "checkin").trim().toLowerCase();
    return CHECKIN_KIDS_ACTIONS.includes(key) ? key : "checkin";
  }

  function normalizeChurchLifeView(viewName) {
    const key = String(viewName || "overview").trim().toLowerCase();
    const canonical = CHURCH_LIFE_VIEW_ALIASES[key] || key;
    if (!ENABLE_GROUPS_TIER && canonical === "groups") return "followups";
    if (!ENABLE_VOLUNTEERS_TIER && canonical === "volunteers") return "services";
    return CHURCH_LIFE_VIEWS.includes(canonical) ? canonical : "overview";
  }

  function normalizeOperationsChildrenSourceFilter(sourceName) {
    const value = String(sourceName || "ALL").trim().toUpperCase();
    return ["ALL", "HOUSEHOLD", "WALK_IN"].includes(value) ? value : "ALL";
  }

  function readOperationsChildrenFilters() {
    state.operationsChildrenFilters.search = String(el.operationsChildrenSearchInput?.value || "").trim();
    state.operationsChildrenFilters.source = normalizeOperationsChildrenSourceFilter(el.operationsChildrenSourceFilter?.value);
  }

  function writeOperationsChildrenFilters() {
    if (el.operationsChildrenSearchInput) {
      el.operationsChildrenSearchInput.value = String(state.operationsChildrenFilters.search || "");
    }
    if (el.operationsChildrenSourceFilter) {
      el.operationsChildrenSourceFilter.value = normalizeOperationsChildrenSourceFilter(state.operationsChildrenFilters.source);
    }
  }

  function operationsChildrenFiltersActive() {
    return !!String(state.operationsChildrenFilters.search || "").trim() ||
      normalizeOperationsChildrenSourceFilter(state.operationsChildrenFilters.source) !== "ALL";
  }

  function filterOperationsChildrenRows(rows) {
    const search = String(state.operationsChildrenFilters.search || "").trim().toLowerCase();
    const sourceFilter = normalizeOperationsChildrenSourceFilter(state.operationsChildrenFilters.source);
    return (Array.isArray(rows) ? rows : []).filter((row) => {
      const source = String(row?.source || "").trim().toUpperCase();
      if (sourceFilter !== "ALL" && source !== sourceFilter) {
        return false;
      }
      if (!search) {
        return true;
      }
      const haystack = [
        row?.childName,
        row?.childMemberName,
        row?.parentMemberName,
        row?.parentName,
        row?.relationship,
        row?.schoolGrade,
        source === "WALK_IN" ? "walk in" : "household",
      ]
        .map((value) => String(value || "").trim().toLowerCase())
        .filter(Boolean)
        .join(" ");
      return haystack.includes(search);
    });
  }

  function churchLifeVisiblePanels(viewName = state.operationsView) {
    const view = normalizeChurchLifeView(viewName);
    if (isCommunicationsTab()) {
      if (view === "followups") return ["operationsViewFollowups"];
      if (view === "broadcasts") return ["operationsViewBroadcasts"];
    }
    return CHURCH_LIFE_VIEW_PANELS[view] || CHURCH_LIFE_VIEW_PANELS.overview;
  }

  function isCommunicationsTab() {
    return state.currentTab === "communications";
  }

  function syncOperationsShellMode() {
    if (!el.operationsPanel) return;
    const churchLifeActive = state.currentTab === "operations";
    const commsActive = isCommunicationsTab();
    el.operationsPanel.classList.toggle("church-life-shell", churchLifeActive);
    el.operationsPanel.classList.toggle("comms-shell", commsActive);
  }

  function communicationsEntryView(entryName) {
    const entry = String(entryName || "").trim().toLowerCase();
    if (entry === "broadcasts" || entry === "messaging") return "broadcasts";
    return "followups";
  }

  function communicationsEntryTargetId(entryName) {
    const entry = String(entryName || "").trim().toLowerCase();
    if (entry === "visitors") return "communicationsVisitorsCard";
    if (entry === "broadcasts") return "communicationsBroadcastsCard";
    if (entry === "messaging") return "communicationsMessagingCard";
    return "communicationsFollowupsCard";
  }

  function syncCommunicationsEntryPanels() {
    const commsActive = isCommunicationsTab();
    const entry = String(state.communicationsEntry || "").trim().toLowerCase();
    const showVisitors = commsActive && entry === "visitors";
    const showMessaging = commsActive && entry === "messaging";
    const showBroadcasts = commsActive && entry === "broadcasts";
    const showFollowups = !commsActive || (!showVisitors && !showBroadcasts && !showMessaging);

    if (el.communicationsFollowupsStack) {
      el.communicationsFollowupsStack.classList.toggle("hidden", commsActive ? !showFollowups : false);
    }
    if (el.communicationsVisitorsCard) {
      el.communicationsVisitorsCard.classList.toggle("hidden", !commsActive || !showVisitors);
    }
    if (el.communicationsBroadcastsStack) {
      el.communicationsBroadcastsStack.classList.toggle("hidden", commsActive ? !showBroadcasts : false);
    }
    if (el.communicationsMessagingCard) {
      el.communicationsMessagingCard.classList.toggle("hidden", commsActive ? !showMessaging : false);
    }
    if (el.operationsFollowupMembersCard) {
      el.operationsFollowupMembersCard.classList.toggle("hidden", !commsActive || !showFollowups);
    }
  }

  function syncCommunicationsGuideUi() {
    syncOperationsShellMode();
    const commsActive = isCommunicationsTab();
    const entry = String(state.communicationsEntry || "").trim().toLowerCase();
    const visitorsActive = commsActive && entry === "visitors";
    const broadcastsActive = commsActive && entry === "broadcasts";
    const messagingActive = commsActive && entry === "messaging";
    if (el.operationsTitle) {
      el.operationsTitle.textContent = commsActive
        ? "Comms"
        : CHURCH_LIFE_VIEW_TITLE[String(state.operationsView || "overview").trim().toLowerCase()] || "Overview";
    }
    if (el.operationsShellChip) el.operationsShellChip.textContent = commsActive ? "Comms" : "Church Life";
    if (el.refreshOperationsBtn) el.refreshOperationsBtn.textContent = "Refresh";
    if (el.communicationsGuideCard) {
      el.communicationsGuideCard.classList.toggle("hidden", !commsActive);
    }

    $$("[data-communications-entry]").forEach((button) => {
      const entry = String(button.getAttribute("data-communications-entry") || "").trim().toLowerCase();
      const active = commsActive && entry === String(state.communicationsEntry || "").trim().toLowerCase();
      button.classList.toggle("is-active", active);
      button.classList.toggle("a", active);
      button.setAttribute("aria-pressed", active ? "true" : "false");
    });

    if (el.operationsFollowupsTitle) {
      el.operationsFollowupsTitle.textContent = commsActive ? "Member follow-ups" : "Pastoral care";
    }
    if (el.createFollowupBtn) el.createFollowupBtn.textContent = commsActive ? "Create follow-up" : "New case";
    if (el.operationsFollowupsMeta) {
      el.operationsFollowupsMeta.textContent = commsActive
        ? "Work the member care queue here. Use Visitor queue for guest intake and Broadcasts for outgoing messages."
        : "Keep pastoral care visible here. Use Comms to work the live visitor queue, member follow-ups, and broadcasts.";
    }
    if (el.operationsFollowupMembersMeta) {
      el.operationsFollowupMembersMeta.textContent = commsActive
        ? "Member-linked follow-ups appear here so the team can act from real people, not only tasks."
        : "Care-linked members appear here when the team needs member context close to the care queue.";
    }
    if (el.operationsVisitorsContext) {
      el.operationsVisitorsContext.classList.toggle("hidden", !visitorsActive);
    }
    if (el.operationsVisitorsIntro) {
      el.operationsVisitorsIntro.classList.toggle("hidden", !visitorsActive);
    }
    if (el.operationsVisitorsTitle) {
      el.operationsVisitorsTitle.textContent = visitorsActive ? "Visitor queue" : commsActive ? "Visitor queue" : "Visitor signals";
    }
    if (el.runAutoFollowupsBtn) {
      el.runAutoFollowupsBtn.textContent = visitorsActive
        ? "Run visitor follow-ups"
        : commsActive
          ? "Run visitor follow-ups"
          : "Open Comms";
    }
    if (el.operationsBroadcastsTitle) el.operationsBroadcastsTitle.textContent = "Broadcasts";
    if (el.sendBroadcastBtn) el.sendBroadcastBtn.textContent = commsActive ? "Send broadcast message" : "Send broadcast";
    if (el.operationsBroadcastsMeta) {
      el.operationsBroadcastsMeta.textContent = commsActive
        ? broadcastsActive
          ? "Review sent messages and audience reach here."
          : messagingActive
            ? "Saved audiences and reusable templates stay together here."
            : "Broadcasts, audiences, and templates stay together in Comms."
        : "Keep communication history close to the rest of Church Life, without turning this screen into a marketing dashboard.";
    }
    if (el.operationsMessagingAudiencesTitle) {
      el.operationsMessagingAudiencesTitle.textContent = commsActive ? "Audiences" : "Saved audiences";
    }
    if (el.operationsMessagingTemplatesTitle) {
      el.operationsMessagingTemplatesTitle.textContent = commsActive ? "Templates" : "Templates";
    }
    syncCommunicationsEntryPanels();
  }

  function setOperationsShellMeta(viewName = state.operationsView) {
    syncCommunicationsGuideUi();
    if (!el.operationsMeta) return;

    const view = normalizeChurchLifeView(viewName);
    if (isCommunicationsTab()) {
      if (view === "broadcasts") {
        el.operationsMeta.textContent = "Broadcast history, saved audiences, and templates stay together here.";
        return;
      }
      if (view === "followups") {
        el.operationsMeta.textContent = "Visitor intake, member follow-ups, and next actions stay together here.";
        return;
      }
      el.operationsMeta.textContent = "Keep visitor intake, follow-ups, broadcasts, and reusable message tools together in Comms.";
      return;
    }

    if (view === "overview") {
      el.operationsMeta.textContent = "Keep today's ministry work clear and easy to act on.";
      return;
    }

    if (view === "attendance") {
      el.operationsMeta.textContent = "Track real attendance history against services without leaving Church Life.";
      return;
    }

    if (view === "services") {
      el.operationsMeta.textContent = "Services, arrivals, registration, events desk, and children desk stay together in one operational workspace.";
      return;
    }

    if (view === "children") {
      el.operationsMeta.textContent = "Children's Church keeps the roster, check-in, pickup, and child profiles together.";
      return;
    }

    if (view === "prayer") {
      el.operationsMeta.textContent = "Prayer inbox keeps care needs visible, assignable, and easy to reopen when context changes.";
      return;
    }

    if (view === "events") {
      el.operationsMeta.textContent = "Manage church events and keep event desk check-in close to the rest of Church Life.";
      return;
    }

    if (view === "volunteers") {
      el.operationsMeta.textContent = "Volunteer governance, rota schedules, ministries, and reviews stay together here.";
      return;
    }

    if (view === "followups") {
      el.operationsMeta.textContent = "Review pastoral care context here. Use Comms for visitor follow-up execution, broadcasts, and messaging.";
      return;
    }

    if (view === "groups") {
      el.operationsMeta.textContent = "Keep groups, leaders, members, and meetings together without mixing them into care follow-ups.";
      return;
    }

    el.operationsMeta.textContent = `${CHURCH_LIFE_VIEW_TITLE[view]} keeps the live ministry flow in view without leaving Church Life.`;
  }

  function scrollToCommunicationsEntry(entryName) {
    const target = $(communicationsEntryTargetId(entryName));
    if (!target) return;
    target.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  function scrollToOperationsSection(sectionId) {
    const target = $(sectionId);
    if (!target) return;
    target.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  function syncCommunicationsEntryForView(viewName) {
    if (!isCommunicationsTab()) return;
    const view = normalizeChurchLifeView(viewName);
    if (view === "followups") {
      if (!["visitors", "followups"].includes(state.communicationsEntry)) {
        state.communicationsEntry = "followups";
      }
      return;
    }
    if (view === "broadcasts") {
      if (!["broadcasts", "messaging"].includes(state.communicationsEntry)) {
        state.communicationsEntry = "broadcasts";
      }
      return;
    }
    state.communicationsEntry = "";
  }

  function openCommunicationsEntry(entryName) {
    const entry = String(entryName || "").trim().toLowerCase();
    if (!entry) return;
    state.communicationsEntry = entry;
    const view = communicationsEntryView(entry);
    setOperationsView(view);
    window.setTimeout(() => scrollToCommunicationsEntry(entry), 120);
  }

  async function runOperationsOverviewAction(actionName, options = {}) {
    const action = String(actionName || "").trim().toLowerCase();
    const serviceId = String(options?.serviceId || "").trim();
    const commsEntry = String(options?.entry || "followups").trim().toLowerCase();

    if (!action) return;
    if (action === "create-service") {
      setOperationsView("services");
      openOperationsServiceCreateDialog();
      return;
    }
    if (action === "door-desk") {
      setOperationsView("services");
      await openOperationsCheckInDesk({ mode: "door", serviceId });
      return;
    }
    if (action === "kids-desk") {
      setOperationsView("services");
      await openOperationsCheckInDesk({ mode: "kids", kidsAction: "checkin", serviceId });
      return;
    }
    if (action === "attendance") {
      setOperationsView("attendance");
      return;
    }
    if (action === "care") {
      setOperationsView("followups");
      return;
    }
    if (action === "comms") {
      state.communicationsEntry = commsEntry;
      state.operationsView = communicationsEntryView(commsEntry);
      switchTab("communications", true);
      return;
    }
    setOperationsView("services");
  }

  function openHomeCareFocusAction(actionName) {
    const action = String(actionName || "").trim().toLowerCase();
    if (!action) return;
    if (action === "prayer") {
      state.operationsView = "prayer";
      switchTab("operations", true);
      return;
    }
    if (action === "visitor-followup") {
      state.communicationsEntry = "visitors";
      state.operationsView = communicationsEntryView("visitors");
      switchTab("communications", true);
      return;
    }
    if (action === "absent-member-care") {
      state.communicationsEntry = "followups";
      state.operationsView = "followups";
      switchTab("communications", true);
    }
  }

  function openHomeLaunch(targetName) {
    const target = String(targetName || "").trim().toLowerCase();
    if (!target) return;
    if (target === "share-giving-link") {
      const joinCode = String(state.church?.joinCode || "").trim().toUpperCase();
      if (!joinCode) {
        toast("Join code is not ready yet. Open Settings and finish church setup first.", "error");
        return;
      }
      void copyToClipboard(`https://churpay.com/g/${encodeURIComponent(joinCode)}`, "Giving link copied for sharing.");
      return;
    }
    if (target === "communications" || target.startsWith("communications:")) {
      const entryName = target.includes(":") ? target.split(":")[1] || "followups" : "followups";
      const entry = ["visitors", "broadcasts", "messaging"].includes(entryName) ? entryName : "followups";
      state.communicationsEntry = entry;
      state.operationsView = communicationsEntryView(entry);
      switchTab("communications", true);
      return;
    }
    if (target.startsWith("operations:")) {
      const viewName = target.split(":")[1] || "overview";
      state.operationsView = normalizeChurchLifeView(viewName);
      switchTab("operations", true);
      return;
    }
    if (target === "operations") {
      switchTab("operations", true, { resetOperationsView: true });
      return;
    }
    switchTab(target, true, { resetOperationsView: target === "operations" });
  }

  function syncChurchLifeViewUi() {
    const currentView = normalizeChurchLifeView(state.operationsView);
    $$("[data-operations-view]").forEach((button) => {
      const isActive = normalizeChurchLifeView(button.getAttribute("data-operations-view")) === currentView;
      button.classList.toggle("is-active", isActive);
      button.classList.toggle("a", isActive);
      button.setAttribute("aria-selected", isActive ? "true" : "false");
    });

    const visiblePanels = new Set(churchLifeVisiblePanels(currentView));
    $$(".operations-view").forEach((panel) => {
      panel.classList.toggle("hidden", !visiblePanels.has(panel.id));
    });
  }

  function setOperationsView(viewName, { refresh = false } = {}) {
    state.operationsView = normalizeChurchLifeView(viewName);
    syncCommunicationsEntryForView(state.operationsView);
    syncChurchLifeViewUi();
    setOperationsShellMeta(state.operationsView);

    if (!["operations", "communications"].includes(state.currentTab) || !state.token) return;
    loadOperationsWorkspace({ view: state.operationsView, force: refresh }).catch((err) => {
      handlePortalLoadError(err, `Could not load ${CHURCH_LIFE_VIEW_TITLE[state.operationsView] || "Church Life"}.`);
    });
  }

  function navTabFor(tabName) {
    if (["finance", "growth", "transactions", "statements", "funds", "qr"].includes(tabName)) return "finance";
    return tabName;
  }

  function kickerForTab(tabName) {
    const navTab = navTabFor(tabName);
    if (navTab === "dashboard") return "Admin Portal";
    if (navTab === "finance") return "Giving & Payments";
    if (navTab === "members") return "People & Roles";
    if (navTab === "operations") return "Church Life";
    if (navTab === "communications") return "Comms & Follow-up";
    if (navTab === "settings") return "Church Setup";
    return "Control Center";
  }

  function workspaceDockConfigForTab(tabName) {
    const navTab = navTabFor(tabName);
    if (navTab === "dashboard" || navTab === "finance" || navTab === "operations" || navTab === "communications") return null;

    return {
      label: "Church workspaces",
      title: "Move through the church portal without repeating shortcut tiles in every panel.",
      tabs: ["finance", "members", "operations", "settings"],
    };
  }

  function renderWorkspaceDock(tabName) {
    if (!el.workspaceDock || !el.workspaceDockActions || !el.workspaceDockLabel || !el.workspaceDockTitle) return;
    el.workspaceDock.classList.add("hidden");
    el.workspaceDockActions.replaceChildren();
  }

  function ensureStatementDateDefaults() {
    if (el.statementFromInput && !el.statementFromInput.value) el.statementFromInput.value = isoStartOfMonthLocal();
    if (el.statementToInput && !el.statementToInput.value) el.statementToInput.value = isoTodayLocal();
  }

  function handlePortalLoadError(err, fallbackMessage) {
    if (!err) return;
    if (err.status === 401) {
      // apiRequest already called onLogout if the user was authenticated.
      // Only call it here as a fallback for requests made without a token.
      if (state.token) {
        void onLogout({ silent: true, reason: "Session expired. Please sign in again." });
      }
      return;
    }
    const message = err?.message || fallbackMessage || "Could not load this view.";
    showInlineStatus(message, "error");
    toast(message, "error");
  }

  function renderAdminAlerts() {
    const unreadCount = Math.max(0, Number(state.adminUnreadNotificationCount || 0));
    const items = Array.isArray(state.adminNotifications) ? state.adminNotifications : [];

    if (el.adminUnreadAlertsBadge) {
      el.adminUnreadAlertsBadge.className = `badge ${unreadCount ? "pending" : "inactive"}`;
      el.adminUnreadAlertsBadge.textContent = unreadCount ? `${formatCount(unreadCount)} unread` : "All read";
    }

    if (el.markAllAdminAlertsReadBtn) {
      el.markAllAdminAlertsReadBtn.disabled = state.adminNotificationsUnavailable || unreadCount <= 0;
    }

    if (el.adminAlertsMeta) {
      if (state.adminNotificationsUnavailable) {
        el.adminAlertsMeta.textContent = "Alerts are unavailable on this deploy right now.";
      } else if (items.length) {
        el.adminAlertsMeta.textContent = `Showing ${formatCount(items.length)} alert(s). ${unreadCount ? `${formatCount(unreadCount)} still unread.` : "Everything is caught up."}`;
      } else {
        el.adminAlertsMeta.textContent = "No alerts yet for this admin account.";
      }
    }

    if (!el.adminAlertsList) return;
    if (state.adminNotificationsUnavailable) {
      el.adminAlertsList.replaceChildren(createEmptyStateNode("Alerts are unavailable on this deploy right now."));
      return;
    }
    if (!items.length) {
      el.adminAlertsList.replaceChildren(createEmptyStateNode("When something happens, your account alerts will appear here."));
      return;
    }

    const fragment = document.createDocumentFragment();
    items.forEach((row) => {
      const id = String(row?.id || "").trim();
      const title = String(row?.title || "Alert").trim() || "Alert";
      const body = String(row?.body || "").trim();
      const type = labelizeToken(row?.type || "ALERT");
      const isUnread = !row?.readAt;
      const article = document.createElement("article");
      article.className = `settings-alert-item${isUnread ? " is-unread" : ""}`;
      const head = document.createElement("div");
      head.className = "settings-alert-item-head";
      const headCopy = document.createElement("div");
      const h3 = document.createElement("h3");
      h3.textContent = title;
      const note = document.createElement("div");
      note.className = "table-note";
      note.textContent = `${type}${row?.createdAt ? ` | ${formatDate(row.createdAt)}` : ""}`;
      headCopy.append(h3, note);
      const badge = document.createElement("span");
      badge.className = `badge ${isUnread ? "pending" : "inactive"}`;
      badge.textContent = isUnread ? "Unread" : "Read";
      head.append(headCopy, badge);
      const para = document.createElement("p");
      para.textContent = body || "No additional message for this alert.";
      const actions = document.createElement("div");
      actions.className = "settings-alert-item-actions";
      if (isUnread) {
        const button = document.createElement("button");
        button.className = "btn ghost";
        button.type = "button";
        button.dataset.adminAlertAction = "read";
        button.dataset.id = id;
        button.textContent = "Mark read";
        actions.appendChild(button);
      } else {
        const span = document.createElement("span");
        span.className = "table-note";
        span.textContent = `Read ${formatDate(row?.readAt || row?.createdAt || "")}`;
        actions.appendChild(span);
      }
      article.append(head, para, actions);
      fragment.appendChild(article);
    });
    el.adminAlertsList.replaceChildren(fragment);
  }

  function renderAdminPushTokens() {
    const tokens = Array.isArray(state.adminPushTokens) ? state.adminPushTokens : [];
    const activeCount = Math.max(0, Number(state.adminPushTokenMeta?.activeTokenCount || tokens.length || 0));

    if (el.adminPushTokensMeta) {
      if (state.adminPushTokenMeta?.unavailable) {
        el.adminPushTokensMeta.textContent = state.adminPushTokenMeta?.error || "Linked mobile device status is unavailable on this deploy.";
      } else if (activeCount) {
        el.adminPushTokensMeta.textContent = `${formatCount(activeCount)} linked mobile push device(s) were found for this admin account.`;
      } else {
        el.adminPushTokensMeta.textContent = "No linked mobile push devices were found for this admin account.";
      }
    }

    if (!el.adminPushTokensList) return;
    if (state.adminPushTokenMeta?.unavailable) {
      el.adminPushTokensList.replaceChildren(createEmptyStateNode("Push device status is unavailable on this deploy."));
      return;
    }
    if (!tokens.length) {
      el.adminPushTokensList.replaceChildren(createEmptyStateNode("No linked mobile devices found."));
      return;
    }

    const fragment = document.createDocumentFragment();
    tokens.forEach((row) => {
      const item = document.createElement("div");
      item.className = "settings-device-item";
      const strong = document.createElement("strong");
      strong.textContent = labelizeToken(row?.platform || "device");
      const token = document.createElement("span");
      token.textContent = String(row?.tokenMasked || row?.deviceId || "Linked device").trim() || "Linked device";
      const meta = document.createElement("span");
      meta.className = "table-note";
      meta.textContent = formatDate(row?.lastSeenAt || row?.createdAt || "");
      item.append(strong, token, meta);
      fragment.appendChild(item);
    });
    el.adminPushTokensList.replaceChildren(fragment);
  }

  function labelizeDeviceMode(mode) {
    const key = String(mode || "").trim().toUpperCase();
    if (key === "DOOR") return "Door desk";
    if (key === "KIDS") return "Kids desk";
    if (key === "VISITOR") return "Visitor desk";
    return labelizeToken(key || "device");
  }

  function findSettingsDeviceAccount(accountId) {
    const id = String(accountId || "").trim();
    if (!id) return null;
    return (Array.isArray(state.settingsDeviceAccounts) ? state.settingsDeviceAccounts : []).find(
      (row) => String(row?.id || "").trim() === id
    ) || null;
  }

  function renderSettingsDeviceAccounts() {
    const rows = Array.isArray(state.settingsDeviceAccounts) ? state.settingsDeviceAccounts : [];
    const unavailable = state.settingsDeviceAccountsUnavailable === true;
    const canManage = isChurchAdminRole(state.profile?.role);
    const counts = rows.reduce(
      (acc, row) => {
        const mode = String(row?.deviceMode || "").trim().toUpperCase();
        if (mode === "DOOR") acc.door += 1;
        else if (mode === "KIDS") acc.kids += 1;
        else if (mode === "VISITOR") acc.visitor += 1;
        return acc;
      },
      { door: 0, kids: 0, visitor: 0 }
    );

    if (el.deviceAccountsMeta) {
      if (unavailable) {
        el.deviceAccountsMeta.textContent = state.settingsDeviceAccountsError || "Desk device controls are unavailable on this deploy right now.";
      } else if (rows.length) {
        el.deviceAccountsMeta.textContent = `${formatCount(rows.length)} desk device(s): ${formatCount(counts.door)} door, ${formatCount(counts.kids)} kids, ${formatCount(counts.visitor)} visitor. These stay outside the member directory.`;
      } else {
        el.deviceAccountsMeta.textContent = "Create dedicated Door, Kids, and Visitor desk logins here. These are device accounts, not member records.";
      }
    }

    const inputs = [
      el.deviceAccountModeSelect,
      el.deviceAccountNameInput,
      el.deviceAccountPhoneInput,
      el.deviceAccountEmailInput,
      el.deviceAccountPasswordInput,
      el.saveDeviceAccountBtn,
      el.refreshDeviceAccountsBtn,
    ].filter(Boolean);
    inputs.forEach((field) => {
      field.disabled = unavailable || !canManage;
    });

    if (!el.deviceAccountsList) return;
    if (unavailable) {
      el.deviceAccountsList.replaceChildren(createEmptyStateNode("Desk device controls are unavailable on this deploy right now."));
      return;
    }
    if (!rows.length) {
      el.deviceAccountsList.replaceChildren(createEmptyStateNode("No desk devices configured yet."));
      return;
    }

    const fragment = document.createDocumentFragment();
    rows.forEach((row) => {
      const accountId = String(row?.id || "").trim();
      const memberId = String(row?.memberId || "").trim();
      const identity = [String(row?.phone || "").trim(), String(row?.email || "").trim()].filter(Boolean).join(" | ") || "No phone or email";
      const updatedAt = row?.updatedAt || row?.createdAt || "";
      const article = document.createElement("article");
      article.className = "settings-device-item";
      const head = document.createElement("div");
      head.className = "settings-device-item-head";
      const headCopy = document.createElement("div");
      const strong = document.createElement("strong");
      strong.textContent = labelizeDeviceMode(row?.deviceMode);
      const note = document.createElement("div");
      note.className = "table-note";
      note.textContent = String(row?.fullName || "").trim() || "Unnamed desk device";
      headCopy.append(strong, note);
      const badge = document.createElement("span");
      badge.className = "badge inactive";
      badge.textContent = labelizeDeviceMode(row?.deviceMode);
      head.append(headCopy, badge);
      const meta = document.createElement("div");
      meta.className = "table-note";
      meta.textContent = `${identity}${memberId ? ` | ${memberId}` : ""}${updatedAt ? ` | Updated ${formatDate(updatedAt)}` : ""}`;
      const actions = document.createElement("div");
      actions.className = "settings-device-item-actions";
      const resetBtn = document.createElement("button");
      resetBtn.className = "btn ghost";
      resetBtn.type = "button";
      resetBtn.dataset.deviceAccountAction = "reset";
      resetBtn.dataset.id = accountId;
      resetBtn.textContent = "Reset password";
      const removeBtn = document.createElement("button");
      removeBtn.className = "btn ghost";
      removeBtn.type = "button";
      removeBtn.dataset.deviceAccountAction = "remove";
      removeBtn.dataset.id = accountId;
      removeBtn.textContent = "Remove device";
      actions.append(resetBtn, removeBtn);
      article.append(head, meta, actions);
      fragment.appendChild(article);
    });
    el.deviceAccountsList.replaceChildren(fragment);
  }

  function renderAdminWhatsAppConsent() {
    const consent = state.adminWhatsAppConsent || createInitialAdminWhatsAppConsentState();
    const unavailable = state.adminWhatsAppConsentUnavailable === true;
    const lastUpdated = consent.profileConsentUpdatedAt || consent.consentUpdatedAt || consent.consentAt || null;

    if (el.adminWhatsAppOptInInput) {
      el.adminWhatsAppOptInInput.checked = consent.whatsappOptIn === true;
      el.adminWhatsAppOptInInput.disabled = unavailable;
    }
    if (el.adminConsentContactInput) {
      el.adminConsentContactInput.checked = consent.consentContact === true;
      el.adminConsentContactInput.disabled = unavailable;
    }
    if (el.adminConsentDataInput) {
      el.adminConsentDataInput.checked = consent.consentData === true;
      el.adminConsentDataInput.disabled = unavailable;
    }
    if (el.saveAdminWhatsAppConsentBtn) {
      el.saveAdminWhatsAppConsentBtn.disabled = unavailable;
    }

    if (el.adminConsentPhoneValue) {
      el.adminConsentPhoneValue.textContent = String(consent.phone || "").trim() || "-";
    }
    if (el.adminConsentWhatsAppNumberValue) {
      el.adminConsentWhatsAppNumberValue.textContent = String(consent.whatsappNumber || "").trim() || "-";
    }
    if (el.adminConsentUpdatedAtValue) {
      el.adminConsentUpdatedAtValue.textContent = lastUpdated ? formatDate(lastUpdated) : "-";
    }

    if (el.adminWhatsAppConsentMeta) {
      if (unavailable) {
        el.adminWhatsAppConsentMeta.textContent = "WhatsApp consent settings are unavailable on this deploy right now.";
      } else if (consent.whatsappOptIn && consent.consentContact && consent.consentData) {
        el.adminWhatsAppConsentMeta.textContent = "WhatsApp messaging is fully enabled for this admin account.";
      } else if (!consent.whatsappOptIn) {
        el.adminWhatsAppConsentMeta.textContent = "Enable WhatsApp updates to allow church messaging for this admin account.";
      } else {
        el.adminWhatsAppConsentMeta.textContent = "Enable both consent toggles to fully sync messaging consent with the church CRM profile.";
      }
    }
  }

  async function loadAdminAlerts() {
    if (el.adminAlertsMeta) el.adminAlertsMeta.textContent = "Loading alerts...";
    if (el.adminAlertsList) {
      el.adminAlertsList.replaceChildren(createEmptyStateNode("Loading alerts..."));
    }

    const [countData, notificationsData] = await Promise.all([
      safeAdminNotificationsRequest(() => apiRequest("/api/notifications/unread-count"), { count: 0 }),
      safeAdminNotificationsRequest(
        () => apiRequest("/api/notifications" + buildQuery({ limit: 20, offset: 0 })),
        { notifications: [], meta: { count: 0, returned: 0, limit: 20, offset: 0 } }
      ),
    ]);

    state.adminUnreadNotificationCount = Number(countData?.count || 0);
    state.adminNotifications = Array.isArray(notificationsData?.notifications) ? notificationsData.notifications : [];
    state.adminNotificationsMeta = notificationsData?.meta || { count: state.adminNotifications.length, returned: state.adminNotifications.length, limit: 20, offset: 0 };
    state.adminNotificationsUnavailable = countData?.unavailable === true || notificationsData?.unavailable === true;
    renderAdminAlerts();
  }

  async function loadAdminPushTokens() {
    const data = await safeAdminNotificationsRequest(() => apiRequest("/api/push-tokens/me"), {
      ok: false,
      tokens: [],
      meta: { activeTokenCount: 0 },
    });
    state.adminPushTokens = Array.isArray(data?.tokens) ? data.tokens : [];
    state.adminPushTokenMeta = Object.assign({ activeTokenCount: state.adminPushTokens.length }, data?.meta || {}, {
      unavailable: data?.unavailable === true,
      error: data?.error || "",
    });
    renderAdminPushTokens();
  }

  async function loadAdminWhatsAppConsent() {
    if (el.adminWhatsAppConsentMeta) el.adminWhatsAppConsentMeta.textContent = "Loading WhatsApp consent...";
    const data = await safeAdminNotificationsRequest(
      () => apiRequest("/api/notifications/whatsapp-consent"),
      { ok: false, consent: createInitialAdminWhatsAppConsentState() }
    );

    if (data?.ok && data?.consent) {
      state.adminWhatsAppConsent = Object.assign(createInitialAdminWhatsAppConsentState(), data.consent || {});
      state.adminWhatsAppConsentUnavailable = false;
    } else {
      state.adminWhatsAppConsent = createInitialAdminWhatsAppConsentState();
      state.adminWhatsAppConsentUnavailable = data?.unavailable === true;
    }
    renderAdminWhatsAppConsent();
  }

  async function safeSettingsDeviceAccountsRequest(read, fallback) {
    try {
      return await read();
    } catch (err) {
      if (err?.status === 404 || err?.status === 405 || err?.status === 503) {
        return Object.assign({}, fallback || {}, {
          ok: false,
          unavailable: true,
          error: err?.message || "Desk device controls are unavailable right now.",
        });
      }
      throw err;
    }
  }

  function clearDeviceAccountForm({ keepMode = true } = {}) {
    if (el.deviceAccountModeSelect && !keepMode) el.deviceAccountModeSelect.value = "DOOR";
    if (el.deviceAccountNameInput) el.deviceAccountNameInput.value = "";
    if (el.deviceAccountPhoneInput) el.deviceAccountPhoneInput.value = "";
    if (el.deviceAccountEmailInput) el.deviceAccountEmailInput.value = "";
    if (el.deviceAccountPasswordInput) el.deviceAccountPasswordInput.value = "";
  }

  async function loadSettingsDeviceAccounts() {
    if (el.deviceAccountsMeta) el.deviceAccountsMeta.textContent = "Loading desk devices...";
    if (el.deviceAccountsList) {
      el.deviceAccountsList.replaceChildren(createEmptyStateNode("Loading desk devices..."));
    }

    const data = await safeSettingsDeviceAccountsRequest(() => apiRequest("/api/admin/device-accounts"), {
      ok: false,
      accounts: [],
    });

    state.settingsDeviceAccounts = Array.isArray(data?.accounts) ? data.accounts : [];
    state.settingsDeviceAccountsUnavailable = data?.unavailable === true;
    state.settingsDeviceAccountsError = String(data?.error || "").trim();
    renderSettingsDeviceAccounts();
  }

  async function onSaveDeviceAccount(event) {
    event.preventDefault();
    if (!el.saveDeviceAccountBtn) return;
    if (!isChurchAdminRole(state.profile?.role)) {
      toast("Only church admins can manage desk devices.", "error");
      return;
    }

    setBusy(el.saveDeviceAccountBtn, true, "Saving...", "Save device account");
    try {
      const body = {
        deviceMode: String(el.deviceAccountModeSelect?.value || "DOOR").trim().toUpperCase(),
        fullName: String(el.deviceAccountNameInput?.value || "").trim(),
        phone: String(el.deviceAccountPhoneInput?.value || "").trim(),
        email: String(el.deviceAccountEmailInput?.value || "").trim(),
        password: String(el.deviceAccountPasswordInput?.value || ""),
      };
      const data = await apiRequest("/api/admin/device-accounts", { method: "POST", body });
      clearDeviceAccountForm();
      await loadSettingsDeviceAccounts();
      toast(`${labelizeDeviceMode(data?.account?.deviceMode || body.deviceMode)} saved.`, "success");
    } catch (err) {
      toast(err?.message || "Could not save desk device.", "error");
    } finally {
      setBusy(el.saveDeviceAccountBtn, false, "Saving...", "Save device account");
    }
  }

  async function resetSettingsDeviceAccountPassword(accountId) {
    const row = findSettingsDeviceAccount(accountId);
    if (!row?.id) return;
    const password = await promptAction({
      title: `Reset ${labelizeDeviceMode(row.deviceMode)} password`,
      body: `Set a new password for ${row.fullName || labelizeDeviceMode(row.deviceMode)}.`,
      label: "New password",
      placeholder: "6+ characters",
      inputType: "password",
      okLabel: "Save password",
    });
    if (password === null) return;
    if (String(password || "").length < 6) {
      toast("Password must be at least 6 characters.", "error");
      return;
    }
    await apiRequest(`/api/admin/device-accounts/${encodeURIComponent(row.id)}/reset-password`, {
      method: "POST",
      body: { password: String(password || "") },
    });
    await loadSettingsDeviceAccounts();
    toast("Desk device password updated.", "success");
  }

  async function removeSettingsDeviceAccount(accountId) {
    const row = findSettingsDeviceAccount(accountId);
    if (!row?.id) return;
    const confirmed = await confirmAction({
      title: `Remove ${labelizeDeviceMode(row.deviceMode)}`,
      body: `Remove device access for ${row.fullName || labelizeDeviceMode(row.deviceMode)}? This device will stop working until recreated.`,
      okLabel: "Remove device",
      okVariant: "danger",
    });
    if (!confirmed) return;

    await apiRequest(`/api/admin/device-accounts/${encodeURIComponent(row.id)}`, { method: "DELETE" });
    await loadSettingsDeviceAccounts();
    toast("Desk device removed.", "info");
  }

  async function loadSettingsWorkspace() {
    const tasks = [loadGrowthSubscription(), loadAdminWhatsAppConsent(), loadAdminPushTokens(), loadSettingsDeviceAccounts()];
    if (isChurchAdminRole(state.profile?.role)) {
      tasks.push(loadPaystackSetupStatus());
    }
    await Promise.all(tasks);
  }

  async function markAdminNotificationRead(notificationId, button = null) {
    const id = String(notificationId || "").trim();
    if (!id) return;
    setBusy(button, true, "Saving...", "Mark read");
    try {
      const data = await safeAdminNotificationsRequest(
        () => apiRequest(`/api/notifications/${encodeURIComponent(id)}/read`, { method: "POST", body: {} }),
        { ok: true }
      );
      if (data?.unavailable) {
        toast(data?.error || "Alerts are unavailable right now.", "info");
        await loadAdminAlerts();
        return;
      }
      const nextReadAt = data?.notification?.readAt || new Date().toISOString();
      state.adminNotifications = state.adminNotifications.map((row) =>
        String(row?.id || "") === id ? Object.assign({}, row, { readAt: nextReadAt }) : row
      );
      state.adminUnreadNotificationCount = Math.max(
        0,
        state.adminNotifications.filter((row) => !row?.readAt).length
      );
      renderAdminAlerts();
      toast("Alert marked read.", "success");
    } finally {
      setBusy(button, false, "Saving...", "Mark read");
    }
  }

  async function markAllAdminNotificationsRead() {
    if (!el.markAllAdminAlertsReadBtn) return;
    setBusy(el.markAllAdminAlertsReadBtn, true, "Saving...", "Mark all read");
    try {
      const data = await safeAdminNotificationsRequest(
        () => apiRequest("/api/notifications/read-all", { method: "POST", body: {} }),
        { ok: true }
      );
      if (data?.unavailable) {
        toast(data?.error || "Alerts are unavailable right now.", "info");
        await loadAdminAlerts();
        return;
      }
      const readAt = new Date().toISOString();
      state.adminNotifications = state.adminNotifications.map((row) => Object.assign({}, row, { readAt }));
      state.adminUnreadNotificationCount = 0;
      renderAdminAlerts();
      toast("All alerts marked read.", "success");
    } finally {
      setBusy(el.markAllAdminAlertsReadBtn, false, "Saving...", "Mark all read");
    }
  }

  async function onSaveAdminWhatsAppConsent(event) {
    event.preventDefault();
    if (!el.saveAdminWhatsAppConsentBtn) return;
    setBusy(el.saveAdminWhatsAppConsentBtn, true, "Saving...", "Save WhatsApp consent");
    try {
      const data = await safeAdminNotificationsRequest(
        () =>
          apiRequest("/api/notifications/whatsapp-consent", {
            method: "PUT",
            body: {
              whatsappOptIn: el.adminWhatsAppOptInInput?.checked === true,
              consentContact: el.adminConsentContactInput?.checked === true,
              consentData: el.adminConsentDataInput?.checked === true,
              consentSource: "member_app",
            },
          }),
        { ok: false, consent: createInitialAdminWhatsAppConsentState() }
      );
      if (!data?.ok || data?.unavailable) {
        state.adminWhatsAppConsentUnavailable = data?.unavailable === true;
        renderAdminWhatsAppConsent();
        throw new Error(data?.error || "WhatsApp consent is unavailable right now.");
      }

      state.adminWhatsAppConsent = Object.assign(createInitialAdminWhatsAppConsentState(), data.consent || {});
      state.adminWhatsAppConsentUnavailable = false;
      if (state.profile) {
        state.profile.consentContact = data.consent?.consentContact === true;
        state.profile.consentData = data.consent?.consentData === true;
        state.profile.consentUpdatedAt = data.consent?.profileConsentUpdatedAt || data.consent?.consentUpdatedAt || null;
      }
      renderAdminWhatsAppConsent();
      toast("WhatsApp consent updated.", "success");
    } finally {
      setBusy(el.saveAdminWhatsAppConsentBtn, false, "Saving...", "Save WhatsApp consent");
    }
  }

  async function loadCurrentTabData(tabName) {
    if (tabName === "dashboard") {
      await loadDashboard();
      return;
    }
    if (tabName === "finance") {
      await loadFinanceWorkspace();
      return;
    }
    if (tabName === "transactions") {
      await loadTransactions();
      return;
    }
    if (tabName === "statements") {
      ensureStatementDateDefaults();
      await loadStatementSummary();
      return;
    }
    if (tabName === "funds") {
      await loadFunds();
      return;
    }
    if (tabName === "qr") {
      await loadFunds();
      return;
    }
    if (tabName === "members") {
      await loadMembers();
      return;
    }
    if (tabName === "operations") {
      await loadOperationsWorkspace();
      return;
    }
    if (tabName === "communications") {
      state.communicationsEntry = state.communicationsEntry || "followups";
      state.operationsView = communicationsEntryView(state.communicationsEntry);
      syncChurchLifeViewUi();
      setOperationsShellMeta(state.operationsView);
      await loadOperationsWorkspace({ view: state.operationsView });
      window.setTimeout(() => scrollToCommunicationsEntry(state.communicationsEntry || "followups"), 120);
      return;
    }
    if (tabName === "settings") {
      await loadSettingsWorkspace();
    }
  }

  function switchTab(tabName, pushHistory = true, options = {}) {
    const requested = String(tabName || "").trim().toLowerCase();
    const resolved = isTabAllowed(requested) ? requested : firstAllowedTab();
    const activePanelTab = resolved === "communications" ? "operations" : resolved;
    const resetOperationsView = !!options?.resetOperationsView;

    if (resolved === "communications") {
      state.communicationsEntry = state.communicationsEntry || "followups";
      state.operationsView = communicationsEntryView(state.communicationsEntry);
    }
    if (resolved === "operations" && resetOperationsView) {
      state.operationsView = "overview";
    }

    state.currentTab = resolved;
    syncCommunicationsEntryForView(state.operationsView);
    syncChurchLifeViewUi();
    setOperationsShellMeta(state.operationsView);

    const activeNavTab = navTabFor(resolved);
    $$(".nav-link[data-tab]").forEach((btn) => {
      const active = btn.getAttribute("data-tab") === activeNavTab;
      btn.classList.toggle("active", active);
      btn.classList.toggle("a", active);
    });
    $$(".admin-finance-subnav [data-jump-tab]").forEach((btn) => {
      const targetTab = String(btn.getAttribute("data-jump-tab") || "").trim();
      const active = targetTab === resolved;
      btn.classList.toggle("is-active", active);
      btn.classList.toggle("a", active);
    });

    $$(".panel[id^='panel-']").forEach((panel) => {
      panel.classList.toggle("hidden", panel.id !== `panel-${activePanelTab}`);
    });

    el.pageTitle.textContent = TAB_TITLE[resolved] || "Admin";
    el.pageKicker.textContent = kickerForTab(resolved);
    renderWorkspaceDock(resolved);

    if (pushHistory) {
      const nextPath = TAB_PATHS[resolved] || TAB_PATHS.dashboard;
      if (window.location.pathname !== nextPath) {
        window.history.pushState({ tab: resolved }, "", nextPath);
      }
    }

    setSidebarOpen(false);
    showInlineStatus("");

    if (!state.token) return;

    loadCurrentTabData(resolved).catch((err) => {
      handlePortalLoadError(err, `Could not load ${TAB_TITLE[resolved] || "this view"}.`);
    });
  }

  async function loginAdmin(identifier, password) {
    const res = await fetch("/api/auth/login/admin", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ identifier, password }),
    });

    const text = await res.text();
    const json = parseJsonSafe(text);
    if (!res.ok) {
      throw new Error((json && json.error) || "Login failed");
    }
    if (!json || (!json.token && !json.requiresTwoFactor)) throw new Error("Login failed");
    return json;
  }

  async function verifyAdminTwoFactor(challengeId, code) {
    const res = await fetch("/api/auth/login/admin/verify-2fa", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ challengeId, code }),
    });

    const text = await res.text();
    const json = parseJsonSafe(text);
    if (!res.ok) {
      throw new Error((json && json.error) || "Two-factor verification failed");
    }
    if (!json || !json.token) throw new Error("Two-factor verification failed");
    return json;
  }

  async function resendAdminTwoFactor(challengeId) {
    const res = await fetch("/api/auth/login/admin/resend-2fa", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ challengeId }),
    });

    const text = await res.text();
    const json = parseJsonSafe(text);
    if (!res.ok) {
      throw new Error((json && json.error) || "Could not resend verification code");
    }
    if (!json || !json.requiresTwoFactor || !json.twoFactor?.challengeId) {
      throw new Error("Could not resend verification code");
    }
    return json;
  }

  async function requestAdminPasswordReset(identifier) {
    const res = await fetch("/api/auth/password-reset/request", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ identifier }),
    });

    const text = await res.text();
    const json = parseJsonSafe(text);
    if (!res.ok) {
      throw new Error((json && json.error) || "Could not start password reset");
    }
    return json;
  }

  async function loadProfile() {
    const data = await apiRequest("/api/auth/me");
    const profile = data && (data.profile || data.member);
    ensureAdminProfile(profile);
    state.profile = profile;

    el.churchName.textContent = profile.fullName || profile.email || profile.phone || "Admin";
    el.adminFullNameInput.value = profile.fullName || "";
    el.adminPhoneInput.value = profile.phone || "";
    el.adminEmailInput.value = profile.email || "";

    if (profile.churchName) {
      el.adminIdentity.textContent = profile.churchName;
    } else {
      el.adminIdentity.textContent = "No church linked";
    }

    const canManageFunds = isChurchAdminRole(profile.role);
    if (el.createFundForm) el.createFundForm.classList.toggle("hidden", !canManageFunds);
  }

  function accountantCheckboxMap() {
    return {
      dashboard: el.accTabDashboard,
      transactions: el.accTabTransactions,
      statements: el.accTabStatements,
      funds: el.accTabFunds,
      qr: el.accTabQr,
      members: el.accTabMembers,
    };
  }

  function setAccountantTabsInUi(tabs) {
    const normalized = normalizeAllowedTabs(tabs).filter((t) => t !== "settings");
    const effective = normalized.length ? normalized : DEFAULT_ACCOUNTANT_TABS.slice();
    const map = accountantCheckboxMap();
    Object.keys(map).forEach((key) => {
      const box = map[key];
      if (!box) return;
      box.checked = effective.includes(key);
    });

    if (el.accountantAccessMeta) {
      el.accountantAccessMeta.textContent = normalized.length
        ? "Saved settings apply immediately for new accountant sessions."
        : "No custom settings saved yet. Showing default access.";
    }
  }

  function readAccountantTabsFromUi() {
    const map = accountantCheckboxMap();
    const selected = [];
    Object.keys(map).forEach((key) => {
      const box = map[key];
      if (box && box.checked) selected.push(key);
    });
    return selected;
  }

  function showAccountantAccessCard(show) {
    if (!el.accountantAccessCard) return;
    el.accountantAccessCard.classList.toggle("hidden", !show);
  }

  function showPayfastSetupCard(show) {
    if (!el.payfastSetupCard) return;
    el.payfastSetupCard.classList.toggle("hidden", !show);
  }

  function showGrowthSubscriptionCard(show) {
    if (!el.growthSubscriptionCard) return;
    el.growthSubscriptionCard.classList.toggle("hidden", !show);
  }

  function setPayfastConnectError(message = "") {
    if (!el.payfastConnectError) return;
    const text = String(message || "").trim();
    el.payfastConnectError.textContent = text;
    el.payfastConnectError.classList.toggle("hidden", !text);
  }

  function renderPayfastStatus(status) {
    state.payfastStatus = status || null;
    if (!el.payfastStatusBadge || !el.payfastStatusMeta) return;

    const connected = !!status?.connected;
    el.payfastStatusBadge.className = `badge ${connected ? "active" : "inactive"}`;
    el.payfastStatusBadge.textContent = connected ? "Connected" : "Not connected";

    if (connected) {
      const connectedAt = status?.connectedAt ? formatDate(status.connectedAt) : "unknown date";
      const merchantIdMasked = status?.merchantIdMasked || "";
      const merchantKeyMasked = status?.merchantKeyMasked || "";
      const parts = [`Connected ${connectedAt}.`];
      if (merchantIdMasked) parts.push(`Merchant ID ${merchantIdMasked}.`);
      if (merchantKeyMasked) parts.push(`Merchant key ${merchantKeyMasked}.`);
      el.payfastStatusMeta.textContent = parts.join(" ");
    } else {
      const lastAttempt = status?.lastAttemptError
        ? ` Last attempt failed: ${status.lastAttemptError}`
        : "";
      el.payfastStatusMeta.textContent =
        "Activate church-level PayFast credentials to start receiving payments directly." + lastAttempt;
    }

    if (el.payfastMaskText) {
      const masked = status?.merchantKeyMasked || "";
      if (masked) {
        el.payfastMaskText.textContent = `Stored merchant key: ${masked}`;
        el.payfastMaskText.classList.remove("hidden");
      } else {
        el.payfastMaskText.textContent = "";
        el.payfastMaskText.classList.add("hidden");
      }
    }

    if (el.payfastDisconnectBtn) {
      el.payfastDisconnectBtn.disabled = !connected;
    }
  }

  async function loadPayfastStatus() {
    if (!isChurchAdminRole(state.profile?.role)) {
      showPayfastSetupCard(false);
      return;
    }
    showPayfastSetupCard(true);
    try {
      const data = await apiRequest("/api/churches/payfast/status");
      renderPayfastStatus(data || {});
    } catch (err) {
      const message = String(err?.message || "");
      if (message.toLowerCase().includes("join a church")) {
        showPayfastSetupCard(false);
        return;
      }
      renderPayfastStatus({ connected: false, lastAttemptError: message || "Could not load PayFast status." });
    }
  }

  function openPayfastConnectDialog() {
    if (!el.payfastConnectDialog) return;
    setPayfastConnectError("");
    if (el.payfastMerchantIdInput) el.payfastMerchantIdInput.value = "";
    if (el.payfastMerchantKeyInput) el.payfastMerchantKeyInput.value = "";
    if (el.payfastPassphraseInput) el.payfastPassphraseInput.value = "";
    if (typeof el.payfastConnectDialog.showModal === "function") {
      el.payfastConnectDialog.showModal();
      window.setTimeout(() => el.payfastMerchantIdInput?.focus(), 20);
    }
  }

  function closePayfastConnectDialog() {
    if (!el.payfastConnectDialog) return;
    if (el.payfastConnectDialog.open && typeof el.payfastConnectDialog.close === "function") {
      el.payfastConnectDialog.close();
    }
    setPayfastConnectError("");
  }

  async function onPayfastConnectSubmit() {
    if (!isChurchAdminRole(state.profile?.role)) {
      toast("Only church admins can connect PayFast.", "error");
      return;
    }

    const merchantId = String(el.payfastMerchantIdInput?.value || "").trim();
    const merchantKey = String(el.payfastMerchantKeyInput?.value || "").trim();
    const passphrase = String(el.payfastPassphraseInput?.value || "").trim();

    if (!merchantId || !merchantKey) {
      setPayfastConnectError("Merchant ID and Merchant Key are required.");
      return;
    }

    setPayfastConnectError("");
    setBusy(el.payfastConnectSubmitBtn, true, "Testing...", "Test & Connect");
    try {
      await apiRequest("/api/churches/payfast/connect", {
        method: "POST",
        body: { merchantId, merchantKey, passphrase },
      });
      await loadPayfastStatus();
      toast("PayFast connected for this church.", "success");
      closePayfastConnectDialog();
    } catch (err) {
      const message = err?.message || "Could not connect PayFast.";
      setPayfastConnectError(message);
      toast(message, "error");
    } finally {
      setBusy(el.payfastConnectSubmitBtn, false, "Testing...", "Test & Connect");
    }
  }

  async function onPayfastDisconnect() {
    if (!isChurchAdminRole(state.profile?.role)) {
      toast("Only church admins can disconnect PayFast.", "error");
      return;
    }
    const confirmed = await confirmAction({
      title: "Disconnect PayFast",
      body: "Disconnect this church PayFast account? New payment checkouts will stop until reconnected.",
      okLabel: "Disconnect",
      okVariant: "danger",
    });
    if (!confirmed) return;

    setPayfastConnectError("");
    setBusy(el.payfastDisconnectBtn, true, "Disconnecting...", "Disconnect");
    try {
      await apiRequest("/api/churches/payfast/disconnect", { method: "POST", body: {} });
      await loadPayfastStatus();
      toast("PayFast disconnected.", "info");
      closePayfastConnectDialog();
    } catch (err) {
      const message = err?.message || "Could not disconnect PayFast.";
      setPayfastConnectError(message);
      toast(message, "error");
    } finally {
      setBusy(el.payfastDisconnectBtn, false, "Disconnecting...", "Disconnect");
    }
  }

  async function loadPaystackSetupStatus() {
    try {
      const data = await apiRequest("/api/churches/paystack/status");
      renderPaystackSetupStatus(data || {});
    } catch (err) {
      renderPaystackSetupStatus({
        connected: false,
        bankAccountCandidates: [],
        lastAttemptError: err?.message || "Could not load Paystack status.",
      });
    }
  }

  async function loadPortalSettings() {
    try {
      const data = await apiRequest("/api/admin/portal-settings");
      state.portalSettingsLoaded = true;
      setAllowedTabs(data?.allowedTabs || []);
      state.portalSettings = Object.assign({ accountantTabs: [], churchOperations: null }, data?.settings || {}, {
        churchOperations: data?.churchOperations || null,
      });

      applyTabVisibility();

      const canEdit = isChurchAdminRole(state.profile?.role);
      showAccountantAccessCard(canEdit);
      showPayfastSetupCard(canEdit);
      showGrowthSubscriptionCard(true);
      if (canEdit) {
        setAccountantTabsInUi(state.portalSettings?.accountantTabs || []);
      }
      if (data?.churchOperations) {
        renderGrowthSubscription({ subscription: data.churchOperations, hasAccess: data.churchOperations?.hasAccess });
      }
    } catch (err) {
      // Fallback for early bootstrap or older deploys.
      state.portalSettingsLoaded = false;
      setAllowedTabs(ADMIN_PORTAL_TABS);
      state.portalSettings = { accountantTabs: [], churchOperations: null };
      applyTabVisibility();

      // If church isn't linked yet, hide the config card to avoid confusion.
      const msg = String(err?.message || "");
      if (msg.toLowerCase().includes("join a church")) {
        showAccountantAccessCard(false);
        showPayfastSetupCard(false);
        showGrowthSubscriptionCard(false);
      }
    }
  }

  async function loadChurch() {
    try {
      const data = await apiRequest("/api/auth/church/me");
      state.church = data && data.church ? data.church : null;
    } catch (err) {
      if (err.status === 404) {
        state.church = null;
      } else {
        throw err;
      }
    }

    if (state.church) {
      const joinCode = String(state.church.joinCode || "").trim().toUpperCase();
      const publicGivingUrl = joinCode ? `https://churpay.com/g/${encodeURIComponent(joinCode)}` : "";
      el.churchSummary.textContent = `Current: ${state.church.name} | Join code: ${state.church.joinCode || "-"}`;
      el.churchNameInput.value = state.church.name || "";
      el.joinCodeInput.value = state.church.joinCode || "";
      if (el.churchLogoUrlInput) el.churchLogoUrlInput.value = state.church.logoUrl || "";
      renderChurchLogoSetupPreview(state.church.logoUrl || "");
      el.saveChurchBtn.textContent = "Update church";
      el.churchName.textContent = state.church.name || el.churchName.textContent;
      if (el.churchGivingLinkInput) el.churchGivingLinkInput.value = publicGivingUrl;
      if (el.copyChurchGivingLinkBtn) el.copyChurchGivingLinkBtn.disabled = !publicGivingUrl;
      if (el.openChurchGivingLinkBtn) el.openChurchGivingLinkBtn.disabled = !publicGivingUrl;
    } else {
      el.churchSummary.textContent = "No church linked yet. Create one below.";
      el.churchNameInput.value = "";
      el.joinCodeInput.value = "";
      if (el.churchLogoUrlInput) el.churchLogoUrlInput.value = "";
      renderChurchLogoSetupPreview("");
      el.saveChurchBtn.textContent = "Create church";
      if (el.churchGivingLinkInput) el.churchGivingLinkInput.value = "";
      if (el.copyChurchGivingLinkBtn) el.copyChurchGivingLinkBtn.disabled = true;
      if (el.openChurchGivingLinkBtn) el.openChurchGivingLinkBtn.disabled = true;
    }
  }

  function renderChurchLogoSetupPreview(logoUrl) {
    const src = String(logoUrl || "").trim();
    if (!el.churchLogoPreviewImg || !el.churchLogoPreviewFallback) return;
    if (src) {
      el.churchLogoPreviewImg.src = src;
      el.churchLogoPreviewImg.classList.remove("hidden");
      el.churchLogoPreviewFallback.classList.add("hidden");
    } else {
      el.churchLogoPreviewImg.removeAttribute("src");
      el.churchLogoPreviewImg.classList.add("hidden");
      el.churchLogoPreviewFallback.classList.remove("hidden");
    }
  }

  function updateFundSelects() {
    const targets = [
      { select: el.txFundSelect, placeholder: "All funds" },
      { select: el.qrFundSelect, placeholder: "Select a fund" },
      { select: el.financeRecurringFundSelect, placeholder: "Select a fund" },
      { select: el.financeGivingLinkFundSelect, placeholder: "Select a fund" },
    ];
    targets.forEach(({ select, placeholder }) => {
      if (!select) return;
      const current = select.value;
      const firstOption = document.createElement("option");
      firstOption.value = "";
      firstOption.textContent = placeholder;
      select.replaceChildren(firstOption);
      state.funds.forEach((fund) => {
        const option = document.createElement("option");
        option.value = fund.id;
        option.textContent = `${fund.name} (${fund.code})`;
        select.appendChild(option);
      });
      if (current) select.value = current;
    });
  }

  async function loadFinanceFundOptions({ force = false } = {}) {
    if (!force && Array.isArray(state.funds) && state.funds.length) {
      updateFundSelects();
      return state.funds;
    }
    const data = await safeFinanceParityRequest(
      () => apiRequest("/api/funds" + buildQuery({ includeInactive: 1, churchId: "me" })),
      { funds: [] }
    );
    state.funds = Array.isArray(data?.funds) ? data.funds : [];
    updateFundSelects();
    return state.funds;
  }

  async function loadFunds() {
    renderSkeletonRows(el.fundsBody, 5, 4);
    const data = await apiRequest("/api/funds" + buildQuery({ includeInactive: 1, churchId: "me" }));
    state.funds = (data && data.funds) || [];

    if (!state.funds.length) {
      if (isChurchAdminRole(state.profile?.role)) {
        renderEmpty(el.fundsBody, 5, "No funds created yet.", "Create first fund", "focusCreateFundBtn");
        window.setTimeout(() => {
          const trigger = $("focusCreateFundBtn");
          if (trigger) trigger.addEventListener("click", () => el.fundNameInput.focus(), { once: true });
        }, 0);
      } else {
        renderEmpty(el.fundsBody, 5, "No funds created yet.");
      }
      updateFundSelects();
      return;
    }

    const canManageFunds = isChurchAdminRole(state.profile?.role);
    renderRowsWithFragment(
      el.fundsBody,
      state.funds.map((fund) => {
        const tr = document.createElement("tr");
        const active = !!fund.active;
        const status = active ? "active" : "inactive";
        const created = fund.createdAt || fund.created_at || "";
        tr.appendChild(createTableCell(fund.name || "-"));
        tr.appendChild(createTableCell(fund.code || "-"));
        const statusTd = document.createElement("td");
        statusTd.appendChild(createBadgeNode(status, active ? "Active" : "Inactive"));
        tr.appendChild(statusTd);
        tr.appendChild(createTableCell(formatDate(created)));
        const actionsTd = document.createElement("td");
        actionsTd.className = "actions-cell";
        if (canManageFunds) {
          const renameBtn = document.createElement("button");
          renameBtn.className = "btn ghost";
          renameBtn.type = "button";
          renameBtn.dataset.action = "rename";
          renameBtn.dataset.id = String(fund.id || "");
          renameBtn.textContent = "Rename";
          const toggleBtn = document.createElement("button");
          toggleBtn.className = "btn ghost";
          toggleBtn.type = "button";
          toggleBtn.dataset.action = "toggle";
          toggleBtn.dataset.id = String(fund.id || "");
          toggleBtn.textContent = active ? "Disable" : "Enable";
          actionsTd.append(renameBtn, toggleBtn);
        } else {
          const meta = createMetaLineNode("Read-only");
          actionsTd.appendChild(meta);
        }
        tr.appendChild(actionsTd);
        return tr;
      })
    );

    updateFundSelects();
  }

  async function loadTotals() {
    const data = await apiRequest("/api/admin/dashboard/totals");
    state.totals = (data && data.totals) || [];
    state.totalsSummary = {
      allTimeTotal: Number(data?.summary?.allTimeTotal || data?.grandTotal || 0),
      currentMonthTotal: Number(data?.summary?.currentMonthTotal || 0),
    };
    if (!state.totals.length) {
      renderEmpty(el.dashboardTotalsBody, 3, "No totals yet.");
      return;
    }

    renderRowsWithFragment(
      el.dashboardTotalsBody,
      state.totals.map((row) => {
        const tr = document.createElement("tr");
        tr.appendChild(createTableCell(row.name || "-"));
        tr.appendChild(createTableCell(row.code || "-"));
        tr.appendChild(createTableCell(formatMoney(row.total)));
        return tr;
      })
    );
  }

  function dashboardDateRange(days) {
    const end = new Date();
    const start = new Date();
    start.setDate(end.getDate() - (Number(days || 14) - 1));
    return { start, end };
  }

  function txQueryFromFilters(filters, offsetOverride) {
    const limit = Math.max(1, Math.min(200, Number(filters.limit || 25)));
    return {
      search: filters.search || "",
      fundId: filters.fundId || "",
      channel: filters.channel || "",
      status: filters.status || "",
      from: filters.from || "",
      to: filters.to || "",
      limit,
      offset: Math.max(0, Number(typeof offsetOverride === "number" ? offsetOverride : state.txMeta.offset || 0)),
    };
  }

  async function loadDashboardTransactions() {
    const data = await apiRequest(
      "/api/admin/dashboard/transactions/recent" +
        buildQuery({
          limit: 1000,
          offset: 0,
        })
    );

    state.dashboardTransactions = (data && data.transactions) || [];
    return data;
  }

  async function loadHomeVisitorFollowupPreview() {
    const data = await safeWorkspaceRequest(
      () => apiRequest("/api/admin/church-life/auto-followups/preview" + buildQuery({ sampleLimit: 24 })),
      {
        firstTimeVisitors: [],
        missedThreeWeeks: [],
        atRiskPredicted: [],
        meta: {},
      }
    );
    state.homeVisitorFollowupPreview = data;
    return data;
  }

  async function loadHomePrayerRequests() {
    const data = await safeWorkspaceRequest(
      () => apiRequest("/api/admin/church-life/prayer-requests" + buildQuery({ limit: 40 })),
      { prayerRequests: [] }
    );
    state.homePrayerRequests = data;
    return data;
  }

  async function loadHomeOperationsOverview() {
    const data = await safeWorkspaceRequest(() => apiRequest("/api/admin/operations/overview"), {
      attention: {},
      snapshot: {},
      trend: { weeks: [], retention4w: 0 },
    });
    state.homeOperationsOverview = data;
    return data;
  }

  async function loadHomeServices() {
    const data = await safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/services" + buildQuery({ limit: 40 })), {
      services: [],
    });
    state.homeServicesData = data;
    return data;
  }

  async function loadHomeChildrenCheckins() {
    const data = await safeWorkspaceRequest(
      () => apiRequest("/api/admin/church-life/children-check-ins" + buildQuery({ status: "open", limit: 40 })),
      { checkIns: [], summary: {}, service: null }
    );
    state.homeChildrenCheckins = data;
    return data;
  }

  async function loadHomeAttendanceData() {
    const data = await safeWorkspaceRequest(() => apiRequest("/api/admin/operations/attendance" + buildQuery({ limit: 8 })), {
      rows: [],
      summary: {},
      meta: {},
    });
    state.homeAttendanceData = data;
    return data;
  }

  async function loadDashboardMemberCount() {
    const data = await safeWorkspaceRequest(
      () => apiRequest("/api/admin/members" + buildQuery({ limit: 1, offset: 0 })),
      { members: [], meta: { count: 0, returned: 0, limit: 1, offset: 0 } }
    );
    state.dashboardMemberCount = Number(data?.meta?.count || data?.members?.length || 0);
    return data;
  }

  function calculateDashboardStats() {
    const tx = state.dashboardTransactions.slice();
    const now = new Date();

    const todayStart = new Date(now);
    todayStart.setHours(0, 0, 0, 0);

    const weekStart = new Date(now);
    weekStart.setDate(now.getDate() - 6);
    weekStart.setHours(0, 0, 0, 0);

    const monthStart = new Date(now.getFullYear(), now.getMonth(), 1);

    let todayTotal = 0;
    let weekTotal = 0;
    let monthTotal = 0;
    const donors = new Set();

    tx.forEach((row) => {
      const status = parseTransactionStatus(row);
      if (!isVisibleFinanceTransactionStatus(status)) return;

      const amount = Number(row.amount || 0);
      const created = new Date(row.createdAt || row.created_at || 0);
      if (!Number.isFinite(amount) || Number.isNaN(created.getTime())) return;

      if (created >= todayStart) todayTotal += amount;
      if (created >= weekStart) weekTotal += amount;
      if (created >= monthStart) monthTotal += amount;

      const donorKey = row.memberPhone || row.memberName || row.memberEmail || "";
      if (donorKey) donors.add(String(donorKey));
    });

    return {
      todayTotal,
      weekTotal,
      monthTotal,
      donorCount: donors.size,
      txCount: tx.length,
    };
  }

  function renderDashboardStats(stats = calculateDashboardStats()) {
    const allTimeTotal = Number(state.totalsSummary?.allTimeTotal || 0);
    const currentMonthTotal = Number(state.totalsSummary?.currentMonthTotal || 0);
    const activeFunds = Array.isArray(state.funds) && state.funds.length
      ? state.funds.filter((row) => row?.active !== false).length
      : state.totals.length;
    const memberCount = Number(state.dashboardMemberCount || state.memberMeta?.count || 0);

    if (el.statMonthTotal) el.statMonthTotal.textContent = currentMonthTotal > 0 ? formatMoney(currentMonthTotal) : "No data yet";
    el.statWeekTotal.textContent = allTimeTotal > 0 ? formatMoney(allTimeTotal) : "No data yet";
    el.statDonors.textContent = memberCount > 0 ? formatCount(memberCount) : "No data yet";
    el.statTransactions.textContent = activeFunds > 0 ? formatCount(activeFunds) : "No data yet";
  }

  function formatHomeLongDate(value) {
    const date = value instanceof Date ? value : new Date(value || Date.now());
    if (Number.isNaN(date.getTime())) return formatDateOnly(value);
    return date.toLocaleDateString(undefined, { weekday: "long", month: "long", day: "numeric" });
  }

  function homeDisplayName(row, fallback) {
    const candidate = [
      row?.fullName,
      row?.memberName,
      row?.visitorName,
      row?.requesterName,
      row?.name,
      row?.title,
      row?.phone,
      row?.email,
    ]
      .map((value) => String(value || "").trim())
      .find(Boolean);
    return candidate || fallback || "Person";
  }

  function compactHomeChurchName(value, fallback = "your church") {
    const raw = String(value || "").trim();
    if (!raw) return fallback;
    const candidates = [
      raw.replace(/\s+Church of Christ$/i, "").trim(),
      raw.replace(/\s+Church$/i, "").trim(),
      raw.replace(/\s+Ministries$/i, "").trim(),
    ].filter(Boolean);
    const shortened = candidates.find((candidate) => candidate.length >= 8 && candidate.length < raw.length);
    return raw.length > 28 && shortened ? shortened : raw;
  }

  function homeMetricValue(value, unavailable = false) {
    if (unavailable || value === null || typeof value === "undefined") return "No data yet";
    return formatCount(value);
  }

  function homeMetricDisplay(value, options = {}) {
    const emptyLabel = String(options?.emptyLabel || "No data yet");
    if (options?.unavailable) return emptyLabel;
    if (value === null || typeof value === "undefined") return emptyLabel;
    const numericValue = Number(value);
    if (options?.treatZeroAsEmpty && Number.isFinite(numericValue) && numericValue <= 0) return emptyLabel;
    return formatCount(value);
  }

  function homeHasGivingData(stats = calculateDashboardStats()) {
    const totalsHaveData = state.totals.some((row) => Number(row?.total || 0) > 0);
    const transactionsHaveData = Number(stats?.txCount || 0) > 0;
    return totalsHaveData || transactionsHaveData;
  }

  function resolveHomeGrowthSubscription() {
    if (state.growthSubscription) return state.growthSubscription;
    const churchOperations = state.portalSettings?.churchOperations;
    if (!churchOperations) return null;
    return normalizeGrowthSubscription({ subscription: churchOperations, hasAccess: churchOperations?.hasAccess });
  }

  function homeGrowthInsightsLocked() {
    if (state.growthSubscription && !state.growthSubscription.unavailable) {
      return state.growthSubscription.hasAccess !== true;
    }
    if (!state.portalSettingsLoaded) return false;
    const churchOperations = state.portalSettings?.churchOperations;
    if (!churchOperations) return true;
    return normalizeGrowthSubscription({ subscription: churchOperations, hasAccess: churchOperations?.hasAccess }).hasAccess !== true;
  }

  function homeGrowthUpgradeMarkup(detail) {
    return `
      <div class="home-focus-card">
        <div class="home-focus-copy">
          <span class="home-focus-chip">Growth insights</span>
          <div class="home-focus-text">
            <h2>Unlock ChurPay Growth insights</h2>
            <p>${escapeHtml(detail || "Activate Growth to bring church health and trend insights into Home.")}</p>
          </div>
        </div>
        <button class="btn primary" type="button" data-jump-tab="settings">Open Growth setup</button>
      </div>
    `;
  }

  function homeGrowthStateText(subscription) {
    if (!subscription) return "Growth status is loading.";
    if (subscription.unavailable) return subscription.error || "Growth status is unavailable right now.";
    const status = String(subscription.status || "SUSPENDED").trim().toUpperCase();
    if (status === "ACTIVE") {
      return subscription.currentPeriodEnd
        ? `Growth active through ${formatDateOnly(subscription.currentPeriodEnd)}.`
        : "Growth is active for this church.";
    }
    if (status === "TRIALING") {
      return subscription.trialDaysRemaining != null
        ? `Trialing with ${formatCount(subscription.trialDaysRemaining)} day${
            Number(subscription.trialDaysRemaining) === 1 ? "" : "s"
          } left.`
        : "Growth trial is active.";
    }
    if ((status === "PAST_DUE" || status === "GRACE") && subscription.graceDaysRemaining != null) {
      return `Billing needs attention with ${formatCount(subscription.graceDaysRemaining)} day${
        Number(subscription.graceDaysRemaining) === 1 ? "" : "s"
      } left before lock.`;
    }
    return "Growth is not active for this church yet.";
  }

  function homeQueueActionLabel(actionTarget) {
    const action = String(actionTarget || "").trim().toLowerCase();
    if (action === "prayer") return "Open prayer";
    if (action === "visitor-followup") return "Open Comms";
    if (action === "absent-member-care") return "Open Comms";
    return "";
  }

  function pickHomePrimaryService(servicesData = state.homeServicesData) {
    const services = Array.isArray(servicesData?.services) ? servicesData.services : [];
    if (!services.length) return null;
    const todayIso = isoTodayLocal();
    const openRows = services.filter((row) => row?.checkInOpen);
    const upcomingRows = services
      .filter((row) => String(row?.serviceDate || "") >= todayIso)
      .sort((a, b) => String(a?.serviceDate || "").localeCompare(String(b?.serviceDate || "")));
    const recentRows = services
      .filter((row) => String(row?.serviceDate || "") < todayIso)
      .sort((a, b) => String(b?.serviceDate || "").localeCompare(String(a?.serviceDate || "")));
    return openRows[0] || upcomingRows[0] || recentRows[0] || services[0] || null;
  }

  function buildHomeDashboardModel(stats = calculateDashboardStats()) {
    const overviewData = state.homeOperationsOverview || {};
    const servicesData = state.homeServicesData || {};
    const childrenData = state.homeChildrenCheckins || {};
    const attendanceData = state.homeAttendanceData || {};
    const visitorPreview = state.homeVisitorFollowupPreview || {};
    const prayerPreview = state.homePrayerRequests || {};
    const growthSubscription = resolveHomeGrowthSubscription();
    const attention = overviewData?.attention || {};
    const snapshot = overviewData?.snapshot || {};
    const attendanceHistoryRows = operationsAttendanceHistoryRows(attendanceData, overviewData);
    const latestRecordedRow = attendanceHistoryRows[0] || null;
    const snapshotAttendance =
      !overviewData?.unavailable && snapshot.attendanceThisSunday != null ? Number(snapshot.attendanceThisSunday || 0) : null;
    const firstTimeVisitorRows = Array.isArray(visitorPreview?.firstTimeVisitors) ? visitorPreview.firstTimeVisitors : [];
    const missedThreeWeeksRows = Array.isArray(visitorPreview?.missedThreeWeeks) ? visitorPreview.missedThreeWeeks : [];
    const atRiskRows = Array.isArray(visitorPreview?.atRiskPredicted) ? visitorPreview.atRiskPredicted : [];
    const prayerRows = Array.isArray(prayerPreview?.prayerRequests) ? prayerPreview.prayerRequests : [];
    const urgentPrayerRows = prayerRows.filter((row) => String(row?.status || "").trim().toUpperCase() === "NEW");
    const childrenCheckIns = Array.isArray(childrenData?.checkIns) ? childrenData.checkIns : [];
    const topFund = state.totals
      .map((row) => ({
        name: String(row?.name || row?.code || "General fund").trim(),
        total: Number(row?.total || 0),
      }))
      .filter((row) => row.name && Number.isFinite(row.total) && row.total > 0)
      .sort((left, right) => right.total - left.total)[0];
    const activeFunds = Array.isArray(state.funds) ? state.funds.filter((row) => row?.active !== false).length : 0;
    const memberCount = Number(state.dashboardMemberCount || state.memberMeta?.count || 0);
    const joinCode = String(state.church?.joinCode || "").trim().toUpperCase();
    const paystackConnected = state.paystackStatus?.connected === true;
    const publicGivingUrl = joinCode ? `https://churpay.com/g/${encodeURIComponent(joinCode)}` : "";
    const firstTimeGuests =
      !overviewData?.unavailable && attention.firstTimeGuests != null
        ? Number(attention.firstTimeGuests || 0)
        : firstTimeVisitorRows.length;
    const followupsDue =
      !overviewData?.unavailable && attention.followupsDue != null
        ? Number(attention.followupsDue || 0)
        : firstTimeVisitorRows.length + missedThreeWeeksRows.length + atRiskRows.length;
    const attendanceThisSunday =
      Number.isFinite(snapshotAttendance) && snapshotAttendance > 0
        ? snapshotAttendance
        : latestRecordedRow?.totalAttendance != null
          ? latestRecordedRow.totalAttendance
          : snapshotAttendance;
    const servicesToday = !overviewData?.unavailable && snapshot.servicesToday != null ? Number(snapshot.servicesToday || 0) : 0;
    const todayIso = isoTodayLocal();
    const primaryService = pickHomePrimaryService(servicesData);
    const primaryServiceStatus = primaryService ? churchLifeServiceStatus(primaryService) : null;
    const churchName = compactHomeChurchName(
      String(state.church?.name || state.profile?.churchName || "your church").trim() || "your church",
      "your church"
    );
    const growthStatus = String(growthSubscription?.status || "SUSPENDED").trim().toUpperCase();
    const growthBadgeLabel = growthSubscription ? `Growth ${growthStatusLabel(growthSubscription)}` : "Growth";
    const growthBadgeClass = growthSubscription ? growthStatusBadgeClass(growthSubscription) : "inactive";
    const primaryServiceLocation = [primaryService?.location || "", primaryService?.campusName || ""].filter(Boolean).join(" • ");
    const primaryServiceMeta = [primaryService?.serviceDate ? formatDateOnly(primaryService.serviceDate) : "", primaryServiceLocation]
      .filter(Boolean)
      .join(" • ");
    const childrenOverviewCount =
      childrenData?.unavailable
        ? latestRecordedRow?.childrenCount ?? null
        : childrenCheckIns.length > 0
          ? childrenCheckIns.length
          : latestRecordedRow?.childrenCount ?? null;
    const latestRecordedVisitors =
      latestRecordedRow?.firstTimeGuests != null
        ? latestRecordedRow.firstTimeGuests
        : !overviewData?.unavailable && attention.firstTimeGuests != null
          ? Number(attention.firstTimeGuests || 0)
          : firstTimeVisitorRows.length;
    const attendanceStateDetail = latestRecordedRow?.serviceDate
      ? `Latest recorded service: ${formatDateOnly(latestRecordedRow.serviceDate)}.`
      : "Attendance will update after the next recorded service.";

    const heroContext = primaryServiceStatus?.label || "Today";
    let heroSummary = primaryService
      ? [primaryService.serviceName || "Service", primaryServiceMeta].filter(Boolean).join(" • ")
      : servicesData?.unavailable
        ? servicesData?.error || "Service timing is unavailable from Home right now."
        : servicesToday > 0
          ? `${formatCount(servicesToday)} service${servicesToday === 1 ? "" : "s"} are scheduled in Church Life today.`
          : "No service is scheduled yet. Start in Church Life and set the next service.";
    let heroLead = "Open Church Life to run the service, Comms for follow-ups, and Finance for giving.";
    if (primaryService?.checkInOpen) {
      heroLead = "Check-in is already live. Keep Church Life and Children's Church close for the rest of the service window.";
    } else if (followupsDue > 0 && firstTimeGuests > 0) {
      heroLead = `${formatCount(followupsDue)} follow-up item${followupsDue === 1 ? "" : "s"} and ${formatCount(firstTimeGuests)} first-time visitor${firstTimeGuests === 1 ? "" : "s"} need attention in Comms.`;
    } else if (followupsDue > 0) {
      heroLead = `${formatCount(followupsDue)} follow-up item${followupsDue === 1 ? "" : "s"} still need a response in Comms.`;
    } else if (urgentPrayerRows.length > 0) {
      heroLead = `${formatCount(urgentPrayerRows.length)} prayer request${urgentPrayerRows.length === 1 ? "" : "s"} are waiting in Church Life.`;
    } else if (growthStatus === "TRIALING") {
      heroLead = "Growth is in trial. Use Home for direction, then act from Church Life, Comms, and Finance.";
    } else if (growthSubscription && growthSubscription.hasAccess !== true) {
      heroLead = "Home stays useful without Growth, but deeper church health signals unlock after activation.";
    }

    const queueItems = [];
    const queueKeys = new Set();
    const addQueueItem = (item) => {
      const key = String(item?.key || "").trim().toLowerCase();
      if (key && queueKeys.has(key)) return;
      if (key) queueKeys.add(key);
      queueItems.push(item);
    };

    if (prayerPreview?.unavailable) {
      addQueueItem({
        key: "prayer-unavailable",
        title: "Prayer inbox unavailable",
        detail: prayerPreview?.error || "Open Church Life to review prayer directly.",
        actionTarget: "prayer",
      });
    } else {
      urgentPrayerRows.slice(0, 2).forEach((row) =>
        addQueueItem({
          key: `prayer-${homeDisplayName(row, row?.id || "request")}`,
          title: homeDisplayName(row, "Prayer request"),
          detail: "Needs a response today.",
          actionTarget: "prayer",
        })
      );
    }

    if (visitorPreview?.unavailable) {
      addQueueItem({
        key: "visitor-unavailable",
        title: "Visitor follow-up unavailable",
        detail: visitorPreview?.error || "Open Comms to review visitors directly.",
        actionTarget: "visitor-followup",
      });
    } else {
      firstTimeVisitorRows.slice(0, 2).forEach((row) =>
        addQueueItem({
          key: `visitor-${homeDisplayName(row, row?.visitorId || row?.memberId || "guest")}`,
          title: homeDisplayName(row, "New visitor"),
          detail: "A warm follow-up can help them feel welcomed.",
          actionTarget: "visitor-followup",
        })
      );
      missedThreeWeeksRows.slice(0, 2).forEach((row) =>
        addQueueItem({
          key: `care-${homeDisplayName(row, row?.memberId || "member")}`,
          title: homeDisplayName(row, "Member care"),
          detail: "Hasn't been seen in a few weeks.",
          actionTarget: "absent-member-care",
        })
      );
      atRiskRows.slice(0, 1).forEach((row) =>
        addQueueItem({
          key: `risk-${homeDisplayName(row, row?.memberId || "member")}`,
          title: homeDisplayName(row, "At-risk member"),
          detail: "Recent signals suggest a check-in could help.",
          actionTarget: "absent-member-care",
        })
      );
    }

    if (!queueItems.length) {
      addQueueItem({
        key: "calm-day",
        title: "No one is waiting for a follow-up right now.",
        detail: "Open Comms for follow-ups or Prayer in Church Life if you need a deeper review.",
        actionTarget: "",
      });
    }

    let nextActionTarget = "operations:services";
    let nextActionLabel = primaryService ? "Manage Service" : "Create Service";
    let nextActionSummary = primaryService
      ? [primaryServiceStatus?.label || "Published", primaryServiceMeta].filter(Boolean).join(" • ")
      : "Set up the next service in Church Life.";
    if (servicesData?.unavailable && !primaryService) {
      nextActionSummary = servicesData?.error || "Service readiness is unavailable right now.";
    } else if (primaryService?.checkInOpen) {
      nextActionSummary = "Church Life is live for the current service window.";
    }

    let readinessTitle = primaryService?.serviceName || "No current service";
    let readinessSummary = primaryService
      ? [primaryServiceMeta, primaryServiceStatus?.label || ""].filter(Boolean).join(" • ")
      : servicesData?.unavailable
        ? servicesData?.error || "Service readiness is unavailable right now."
        : "No current service is loaded on Home right now.";
    let readinessService = "Status";
    let readinessSchedule = primaryServiceStatus?.label || (servicesData?.unavailable ? "Unavailable" : "No service");
    let readinessStatus = (() => {
      if (primaryService?.checkInOpen) return "Check-in is live now. Keep Church Life open for the rest of the service window.";
      if (primaryService?.published === false) return "This service is still in draft. Publish it from Church Life before it starts.";
      if (primaryService?.isClosed) return "This service is closed. Open the next service in Church Life if you need to prepare ahead.";
      if (primaryService) return "This service is ready to manage from Church Life.";
      if (servicesData?.unavailable) return servicesData?.error || "Service timing is unavailable right now.";
      return "No service is scheduled yet. Create the next service in Church Life.";
    })();
    let readinessVolunteer = (() => {
      const parts = [];
      if (childrenCheckIns.length) parts.push(`${formatCount(childrenCheckIns.length)} children checked in`);
      if (followupsDue > 0) parts.push(`${formatCount(followupsDue)} follow-up item${followupsDue === 1 ? "" : "s"} open in Comms`);
      return parts.length ? `${parts.join(" • ")}.` : nextActionSummary;
    })();

    const activationSteps = [
      {
        done: activeFunds > 0,
        label: "Create your first fund",
        actionLabel: "Open Funds",
        actionTarget: "funds",
      },
      {
        done: !!joinCode,
        label: "Share your giving link",
        actionLabel: "Copy giving link",
        actionTarget: "share-giving-link",
      },
      {
        done: paystackConnected,
        label: "Connect Paystack",
        actionLabel: "Open Settings",
        actionTarget: "settings",
      },
      {
        done: memberCount > 1,
        label: "Invite your first team member",
        actionLabel: "Open People",
        actionTarget: "members",
      },
    ];
    const activationDone = activationSteps.filter((step) => step.done).length;
    const nextActivationStep = activationSteps.find((step) => !step.done) || null;
    if (activationDone < activationSteps.length) {
      readinessTitle = "Finish church setup";
      readinessSummary = `${formatCount(activationDone)} of ${formatCount(activationSteps.length)} activation steps complete`;
      readinessService = "Next step";
      readinessSchedule = nextActivationStep?.label || "Setup complete";
      readinessStatus = nextActivationStep
        ? `${nextActivationStep.label} so your team can start receiving donations and using the admin portal with confidence.`
        : "Your church setup is complete.";
      readinessVolunteer = activationSteps
        .map((step) => `${step.done ? "Done" : "Pending"}: ${step.label}`)
        .join(" • ");
      nextActionLabel = nextActivationStep?.actionLabel || "Open setup";
      nextActionTarget = nextActivationStep?.actionTarget || "settings";
      nextActionSummary = publicGivingUrl ? `Giving link ready: ${publicGivingUrl}` : readinessVolunteer;
    }

    const careLoad = urgentPrayerRows.length + followupsDue;
    const healthSignals = [
      {
        label: "Attendance",
        state:
          attendanceThisSunday == null
            ? "No data yet"
            : `${formatCount(attendanceThisSunday)} recorded`,
        detail:
          Number.isFinite(snapshotAttendance) && snapshotAttendance > 0
            ? primaryService
              ? `${primaryServiceStatus?.label || "Published"}${primaryService?.location ? ` at ${primaryService.location}` : ""}.`
              : servicesToday > 0
                ? `${formatCount(servicesToday)} service${servicesToday === 1 ? "" : "s"} on today's calendar.`
                : attendanceStateDetail
            : attendanceStateDetail,
      },
      {
        label: "Giving",
        state: homeHasGivingData(stats) ? formatMoney(Number(stats?.monthTotal || 0)) : "No data yet",
        detail: topFund
          ? `${topFund.name} is leading at ${formatMoney(topFund.total)} in the current Home window.`
          : "Fund momentum will show here once giving starts landing.",
      },
      {
        label: "Follow-ups",
        state: careLoad === 0 ? "Clear" : `${formatCount(careLoad)} open`,
        detail:
          careLoad === 0
            ? "No urgent care backlog is visible in Home right now."
            : `${formatCount(careLoad)} prayer or follow-up item${careLoad === 1 ? "" : "s"} need attention.`,
      },
      {
        label: "First-time visitors",
        state: latestRecordedVisitors === 0 ? "None" : `${formatCount(latestRecordedVisitors)} new`,
        detail:
          latestRecordedVisitors === 0
            ? "No first-time guests are waiting for follow-up."
            : `${formatCount(latestRecordedVisitors)} first-time guest${
                latestRecordedVisitors === 1 ? "" : "s"
              } need a welcome touch.`,
      },
    ];

    let growthSnapshotNote = "Simple signals for growth-aware churches: use them for direction, then execute from Church Life and Finance.";
    if (growthSubscription?.status === "TRIALING") {
      growthSnapshotNote = growthSubscription.trialDaysRemaining != null
        ? `Growth trial is active with ${formatCount(growthSubscription.trialDaysRemaining)} day${
            Number(growthSubscription.trialDaysRemaining) === 1 ? "" : "s"
          } left. Use this window to learn the rhythm of attendance, guests, care, and giving.`
        : "Growth trial is active. Use these signals for direction, then act in Church Life and Finance.";
    } else if (growthSubscription?.status === "ACTIVE") {
      growthSnapshotNote = "Growth is active. Use these signals for direction, then move into the real workflow tabs to act.";
    }

    return {
      churchName,
      growthBadgeLabel,
      growthBadgeClass,
      heroState: homeGrowthStateText(growthSubscription),
      heroContext,
      heroSummary,
      heroLead,
      heroDateLine: formatHomeLongDate(new Date()),
      readinessTitle,
      readinessSummary,
      readinessService,
      readinessSchedule,
      readinessStatus,
      readinessVolunteer,
      nextActionLabel,
      nextActionTarget,
      publicGivingUrl,
      attendanceThisSunday,
      childrenOpenCheckins: childrenOverviewCount,
      firstTimeGuests: latestRecordedVisitors,
      followupsDue,
      queueItems,
      healthSignals,
      growthSnapshotNote,
      topFund,
    };
  }

  function renderHomeHero(model) {
    if (el.homeGrowthStatusBadge) {
      el.homeGrowthStatusBadge.className = `home-chip home-growth-badge ${model.growthBadgeClass || "inactive"}`;
      el.homeGrowthStatusBadge.textContent = model.growthBadgeLabel || "Growth";
    }
    if (el.homeHeroTitle) el.homeHeroTitle.textContent = model.churchName;
    if (el.homeHeroContext) el.homeHeroContext.textContent = model.heroContext;
    if (el.homeHeroState) el.homeHeroState.textContent = model.heroState;
    if (el.homeHeroSummary) {
      el.homeHeroSummary.textContent = "Manage giving, view transactions, check members in, and share your QR code.";
    }
    if (el.homeHeroDateLine) el.homeHeroDateLine.textContent = model.heroDateLine;
    if (el.homeHeroLead) el.homeHeroLead.textContent = model.heroLead;
  }

  function renderHomeReadiness(model) {
    if (el.homeReadinessTitle) el.homeReadinessTitle.textContent = model.readinessTitle;
    if (el.homeReadinessSummary) el.homeReadinessSummary.textContent = model.readinessSummary;
    if (el.homeReadinessService) el.homeReadinessService.textContent = model.readinessService;
    if (el.homeReadinessSchedule) el.homeReadinessSchedule.textContent = model.readinessSchedule;
    if (el.homeReadinessStatus) el.homeReadinessStatus.textContent = model.readinessStatus;
    if (el.homeReadinessVolunteer) el.homeReadinessVolunteer.textContent = model.readinessVolunteer;
    if (el.homeReadinessBtn) {
      el.homeReadinessBtn.textContent = model.nextActionLabel || "Manage Service";
      if (model.nextActionTarget) {
        el.homeReadinessBtn.setAttribute("data-home-launch", model.nextActionTarget);
        el.homeReadinessBtn.removeAttribute("data-jump-tab");
      } else {
        el.homeReadinessBtn.removeAttribute("data-home-launch");
        el.homeReadinessBtn.setAttribute("data-jump-tab", "operations");
      }
    }
  }

  function renderHomeMinistryOverview(model) {
    if (el.homeMinistryAttendance) {
      el.homeMinistryAttendance.textContent = homeMetricDisplay(model.attendanceThisSunday, {
        unavailable: state.homeOperationsOverview?.unavailable,
        treatZeroAsEmpty: true,
      });
    }
    if (el.homeMinistryChildren) {
      el.homeMinistryChildren.textContent = homeMetricDisplay(model.childrenOpenCheckins, {
        unavailable: state.homeChildrenCheckins?.unavailable,
        treatZeroAsEmpty: true,
      });
    }
    if (el.homeMinistryVisitors) {
      el.homeMinistryVisitors.textContent = homeMetricValue(model.firstTimeGuests, state.homeVisitorFollowupPreview?.unavailable);
    }
    if (el.homeMinistryFollowupsDue) {
      el.homeMinistryFollowupsDue.textContent = homeMetricValue(model.followupsDue, false);
    }
  }

  function renderHomeFollowupQueue(model) {
    if (!el.homeFollowupQueue) return;
    const fragment = document.createDocumentFragment();
    model.queueItems.slice(0, 2).forEach((item) => {
      const actionTarget = String(item?.actionTarget || "").trim();
      const actionLabel = homeQueueActionLabel(actionTarget);
      const wrapper = document.createElement(actionTarget ? "button" : "article");
      wrapper.className = "home-followup-item";
      if (actionTarget) {
        wrapper.type = "button";
        wrapper.dataset.homeCareAction = actionTarget;
      }
      const copy = document.createElement("span");
      copy.className = "home-followup-copy";
      const strong = document.createElement("strong");
      strong.textContent = item.title || "Follow-up";
      const para = document.createElement("p");
      para.textContent = item.detail || "";
      copy.append(strong, para);
      wrapper.appendChild(copy);
      if (actionLabel) {
        const action = document.createElement("span");
        action.className = "home-followup-action";
        action.textContent = actionLabel;
        wrapper.appendChild(action);
      }
      fragment.appendChild(wrapper);
    });
    el.homeFollowupQueue.replaceChildren(fragment);
  }

  function renderHomeGivingSummary(model, stats = calculateDashboardStats()) {
    if (!el.homeGivingTopFund) return;
    const maxGiving = Math.max(Number(stats?.todayTotal || 0), Number(stats?.monthTotal || 0), 1);
    if (el.homeGivingTodayBar) {
      const todayWidth = homeHasGivingData(stats) ? Math.max(12, (Number(stats?.todayTotal || 0) / maxGiving) * 100) : 0;
      el.homeGivingTodayBar.style.width = `${Math.max(0, Math.min(100, todayWidth))}%`;
    }
    if (el.homeGivingMonthBar) {
      const monthWidth = homeHasGivingData(stats) ? Math.max(12, (Number(stats?.monthTotal || 0) / maxGiving) * 100) : 0;
      el.homeGivingMonthBar.style.width = `${Math.max(0, Math.min(100, monthWidth))}%`;
    }
    if (!homeHasGivingData(stats)) {
      el.homeGivingTopFund.textContent = "No data yet. Completed giving will start filling this strip after the first gift lands.";
      return;
    }
    if (model.topFund) {
      el.homeGivingTopFund.textContent = `${model.topFund.name} is the strongest fund at ${formatMoney(model.topFund.total)}.`;
      return;
    }
    el.homeGivingTopFund.textContent = "Top fund momentum will appear here once giving starts landing.";
  }

  function renderHomeHealthSignals(model) {
    if (!el.homeHealthSignals) return;
    if (homeGrowthInsightsLocked()) {
      if (el.homeHealthNote) {
        el.homeHealthNote.textContent = "Church health and trend insights unlock once ChurPay Growth is active.";
      }
      el.homeHealthSignals.replaceChildren(
        createHomeGrowthUpgradeNode("Activate Growth to unlock church health signals and trend insights on Home.")
      );
      return;
    }
    if (el.homeHealthNote) {
      el.homeHealthNote.textContent = model.growthSnapshotNote;
    }
    const fragment = document.createDocumentFragment();
    model.healthSignals.forEach((signal) => {
      const article = document.createElement("article");
      article.className = "home-signal-item";
      const head = document.createElement("div");
      head.className = "home-signal-head";
      const label = document.createElement("span");
      label.className = "home-signal-label";
      label.textContent = signal.label || "Signal";
      const stateNode = document.createElement("span");
      stateNode.className = "home-signal-state";
      stateNode.textContent = signal.state || "No data yet";
      head.append(label, stateNode);
      const para = document.createElement("p");
      para.textContent = signal.detail || "";
      article.append(head, para);
      fragment.appendChild(article);
    });
    el.homeHealthSignals.replaceChildren(fragment);
  }

  function renderHomeDashboard(stats = calculateDashboardStats()) {
    const model = buildHomeDashboardModel(stats);
    renderHomeHero(model);
    renderHomeReadiness(model);
    renderHomeMinistryOverview(model);
    renderHomeFollowupQueue(model);
    renderHomeGivingSummary(model, stats);
    renderHomeHealthSignals(model);
  }

  function renderDashboardRecent() {
    const allRows = state.dashboardTransactions
      .filter((tx) => {
        const status = parseTransactionStatus(tx);
        return isVisibleFinanceTransactionStatus(status);
      });
    const rows = allRows.slice(0, 3);
    if (el.dashboardRecentCount) {
      if (allRows.length > 0) {
        el.dashboardRecentCount.classList.remove("hidden");
        el.dashboardRecentCount.textContent = `${formatCount(allRows.length)} recent`;
      } else {
        el.dashboardRecentCount.classList.add("hidden");
        el.dashboardRecentCount.textContent = "";
      }
    }
    if (!rows.length) {
      renderEmpty(el.dashboardRecentBody, 4, "No recent transactions yet.");
      return;
    }

    renderRowsWithFragment(
      el.dashboardRecentBody,
      rows.map((tx) => {
        const tr = document.createElement("tr");
        const status = parseTransactionStatus(tx);
        tr.appendChild(createTableCell(formatPayerDisplay(tx)));
        tr.appendChild(createTableCell(formatMoney(tx.amount)));
        tr.appendChild(createTableCell(tx.fundName || tx.fundCode || "-"));
        const statusTd = document.createElement("td");
        statusTd.appendChild(createBadgeNode(statusBadgeClass(status), labelizeToken(status, "Paid")));
        tr.appendChild(statusTd);
        return tr;
      })
    );
  }

  function renderChart(stats = calculateDashboardStats()) {
    if (homeGrowthInsightsLocked()) {
      if (el.homeChartNote) {
        el.homeChartNote.textContent = "Trend insights unlock once ChurPay Growth is active.";
      }
      if (el.chartSkeleton) el.chartSkeleton.classList.add("hidden");
      if (el.donationChart) el.donationChart.classList.add("hidden");
      if (el.homeChartState) {
        el.homeChartState.classList.remove("hidden");
        el.homeChartState.replaceChildren(
          createHomeGrowthUpgradeNode("Activate Growth to unlock trend insights and a calmer giving read on Home.")
        );
      }
      return;
    }

    if (!homeHasGivingData(stats)) {
      if (el.homeChartNote) {
        el.homeChartNote.textContent = "Recent generosity will appear here after the first completed gift.";
      }
      if (el.chartSkeleton) el.chartSkeleton.classList.add("hidden");
      if (el.donationChart) el.donationChart.classList.add("hidden");
      if (el.homeChartState) {
        el.homeChartState.classList.remove("hidden");
        el.homeChartState.replaceChildren(
          createEmptyStateNode("No data yet. Recent generosity will appear here after the first completed gift.")
        );
      }
      return;
    }

    if (el.homeChartNote) {
      el.homeChartNote.textContent = "A restrained giving-direction view for Home. Use Finance when you need the full financial picture.";
    }
    if (el.homeChartState) {
      el.homeChartState.classList.add("hidden");
      el.homeChartState.replaceChildren();
    }
    const days = Number(state.chartDays || 14);
    const range = dashboardDateRange(days);

    const daily = new Map();
    const labels = [];
    const cursor = new Date(range.start);

    while (cursor <= range.end) {
      const key = cursor.toISOString().slice(0, 10);
      labels.push(key);
      daily.set(key, 0);
      cursor.setDate(cursor.getDate() + 1);
    }

    state.dashboardTransactions.forEach((tx) => {
      const status = parseTransactionStatus(tx);
      if (!isVisibleFinanceTransactionStatus(status)) return;
      const created = new Date(tx.createdAt || tx.created_at || "");
      if (Number.isNaN(created.getTime())) return;
      const key = created.toISOString().slice(0, 10);
      if (!daily.has(key)) return;
      const amount = Number(tx.amount || 0);
      daily.set(key, (daily.get(key) || 0) + (Number.isFinite(amount) ? amount : 0));
    });

    const values = labels.map((k) => daily.get(k) || 0);
    const max = Math.max(...values, 1);

    el.chartSkeleton.classList.add("hidden");
    el.donationChart.classList.remove("hidden");
    el.donationChart.style.setProperty("--bars", String(labels.length));

    const chartFragment = document.createDocumentFragment();
    labels.forEach((key) => {
      const value = daily.get(key) || 0;
      const pct = Math.max(4, (value / max) * 100);
      const date = new Date(key + "T00:00:00");
      const bar = document.createElement("div");
      bar.className = "chart-bar";
      bar.style.height = `${pct}%`;
      bar.dataset.value = formatMoney(value);
      const span = document.createElement("span");
      span.textContent = formatDateShort(date);
      bar.appendChild(span);
      chartFragment.appendChild(bar);
    });
    el.donationChart.replaceChildren(chartFragment);
  }

  async function loadDashboard() {
    renderSkeletonRows(el.dashboardRecentBody, 4, 5);
    renderSkeletonRows(el.dashboardTotalsBody, 3, 4);
    el.chartSkeleton.classList.remove("hidden");
    el.donationChart.classList.add("hidden");
    if (el.homeChartState) {
      el.homeChartState.classList.add("hidden");
      el.homeChartState.replaceChildren();
    }

    await Promise.all([
      loadTotals(),
      loadDashboardMemberCount(),
      loadDashboardTransactions(),
      loadHomeVisitorFollowupPreview(),
      loadHomePrayerRequests(),
      loadHomeOperationsOverview(),
      loadHomeServices(),
      loadHomeChildrenCheckins(),
      loadHomeAttendanceData(),
    ]);
    const stats = calculateDashboardStats();
    renderDashboardStats(stats);
    renderHomeDashboard(stats);
    renderDashboardRecent();
    renderChart(stats);
  }

  function financeSummaryText(currentValue, previousValue, pct, previousLabel) {
    const current = Number(currentValue || 0);
    const previous = Number(previousValue || 0);
    if (!Number.isFinite(current) || !Number.isFinite(previous)) return "No comparison available yet.";
    if (current === 0 && previous === 0) return "No movement yet.";
    if (previous === 0 && current > 0) return `New growth vs ${previousLabel || "last month"}.`;
    return `${formatPercentChange(pct)} vs ${previousLabel || "last month"}`;
  }

  function financeRecurringFrequencyLabel(value) {
    const key = String(value || "").trim().toLowerCase();
    if (key === "1" || key === "weekly") return "Weekly";
    if (key === "2" || key === "biweekly") return "Every 2 weeks";
    if (key === "3" || key === "monthly") return "Monthly";
    if (key === "4" || key === "quarterly") return "Quarterly";
    if (key === "5" || key === "biannually" || key === "semiannually") return "Every 6 months";
    if (key === "6" || key === "annually" || key === "yearly") return "Yearly";
    return "Recurring";
  }

  function financeRecurringIsCancelable(status) {
    const normalized = String(status || "").trim().toUpperCase();
    return normalized === "ACTIVE" || normalized === "PENDING_SETUP";
  }

  function renderFinanceReconcileStrip(overview = {}) {
    if (!el.financeReconcileStrip) return;
    const providerBreakdown = Array.isArray(overview.providerBreakdown) ? overview.providerBreakdown : [];
    const byProvider = new Map(providerBreakdown.map((row) => [String(row?.provider || "").toLowerCase(), row]));
    const pendingCash = overview.pendingCash || {};
    const anonymous = overview.anonymousGiving || {};
    const items = [
      { label: "Paystack", amount: byProvider.get("paystack")?.amount || 0, count: byProvider.get("paystack")?.count || 0 },
      {
        label: "Cash pending",
        amount: pendingCash.amount || 0,
        count: pendingCash.count || 0,
        needsAction: Number(pendingCash.count || 0) > 0,
      },
      {
        label: "Manual/cash",
        amount: (byProvider.get("manual")?.amount || 0) + (byProvider.get("cash")?.amount || 0),
        count: (byProvider.get("manual")?.count || 0) + (byProvider.get("cash")?.count || 0),
      },
      { label: "Anonymous", amount: anonymous.amount || 0, count: anonymous.count || 0 },
    ];

    el.financeReconcileStrip.replaceChildren(
      ...items.map((item) => {
        const chip = document.createElement("span");
        if (item.needsAction) chip.classList.add("needs-action");
        chip.textContent = `${item.label}: ${formatMoney(item.amount)} · ${formatCount(item.count)}`;
        return chip;
      })
    );
  }

  function formatMonthLabel(value) {
    if (!value) return "-";
    const date = new Date(`${String(value).slice(0, 10)}T00:00:00.000Z`);
    if (Number.isNaN(date.getTime())) return formatDateOnly(value);
    return new Intl.DateTimeFormat("en-ZA", {
      month: "short",
      year: "numeric",
      timeZone: "UTC",
    }).format(date);
  }

  function renderFinanceMonthlyGraph(rows = [], overview = {}) {
    if (!el.financeMonthlyGraph) return;
    const data = Array.isArray(rows) ? rows : [];
    if (!data.length) {
      const empty = document.createElement("div");
      empty.className = "empty-state finance-monthly-empty";
      empty.textContent = "No month-by-month statement data yet.";
      el.financeMonthlyGraph.replaceChildren(empty);
      if (el.financeProjectionMeta) el.financeProjectionMeta.textContent = "";
      return;
    }

    const maxValue = Math.max(
      1,
      ...data.map((row) => Math.max(Number(row?.income || 0), Number(row?.expenses || 0), Math.abs(Number(row?.net || 0))))
    );
    const fragment = document.createDocumentFragment();
    data.forEach((row) => {
      const income = Number(row?.income || 0);
      const expenses = Number(row?.expenses || 0);
      const net = Number(row?.net || 0);
      const item = document.createElement("div");
      item.className = "finance-month-column";

      const bars = document.createElement("div");
      bars.className = "finance-month-bars";

      const incomeBar = document.createElement("div");
      incomeBar.className = "finance-month-bar income";
      incomeBar.style.height = `${Math.max(income > 0 ? 8 : 2, Math.round((income / maxValue) * 100))}%`;
      incomeBar.title = `Income ${formatMoney(income)}`;

      const expenseBar = document.createElement("div");
      expenseBar.className = "finance-month-bar expense";
      expenseBar.style.height = `${Math.max(expenses > 0 ? 8 : 2, Math.round((expenses / maxValue) * 100))}%`;
      expenseBar.title = `Expenses ${formatMoney(expenses)}`;

      bars.append(incomeBar, expenseBar);

      const label = document.createElement("div");
      label.className = "finance-month-label";
      label.textContent = formatMonthLabel(row?.monthStart);

      const values = document.createElement("div");
      values.className = "finance-month-values";
      values.textContent = `${formatMoney(net)} net`;
      values.title = `${formatMoney(income)} in · ${formatMoney(expenses)} out · ${formatMoney(net)} net`;

      item.append(bars, label, values);
      fragment.appendChild(item);
    });
    el.financeMonthlyGraph.replaceChildren(fragment);

    if (el.financeProjectionMeta) {
      const basis =
        overview.projectionBasis === "previous_month"
          ? "using last month as the projection base"
          : `using this month pace (${formatCount(overview.projectionDaysElapsed || 0)} of ${formatCount(
              overview.projectionDaysInMonth || 0
            )} days)`;
      el.financeProjectionMeta.textContent = `Projected this month: ${formatMoney(
        overview.projectedThisMonthAmount || 0
      )} income, ${formatMoney(overview.projectedThisMonthExpenses || 0)} expenses, ${formatMoney(
        overview.projectedThisMonthNet || 0
      )} net, ${basis}.`;
    }
  }

  function readFinanceDonorFilters() {
    state.financeDonorFilters.search = String(el.financeDonorSearchInput?.value || "").trim();
    state.financeDonorFilters.source = String(el.financeDonorSourceSelect?.value || "").trim().toUpperCase();
    state.financeDonorFilters.offset = 0;
  }

  function syncFinanceGivingLinkAmountUi() {
    const amountType = String(el.financeGivingLinkAmountTypeSelect?.value || "FIXED").trim().toUpperCase();
    const fixedMode = amountType !== "OPEN";
    if (el.financeGivingLinkAmountFixedField) {
      el.financeGivingLinkAmountFixedField.classList.toggle("hidden", !fixedMode);
    }
    if (el.financeGivingLinkAmountFixedInput) {
      el.financeGivingLinkAmountFixedInput.disabled = !fixedMode;
      if (fixedMode) {
        el.financeGivingLinkAmountFixedInput.setAttribute("required", "required");
      } else {
        el.financeGivingLinkAmountFixedInput.removeAttribute("required");
      }
    }
  }

  function renderFinanceRecurringResult() {
    if (!el.financeRecurringResult || !el.financeRecurringResultActions) return;
    const result = state.financeRecurringResult || null;
    if (!result?.checkoutUrl) {
      el.financeRecurringResult.className = "empty-state";
      el.financeRecurringResult.textContent = "Recurring setup details will appear here after you start a plan.";
      el.financeRecurringResultActions.classList.add("hidden");
      return;
    }

    const recurringGiving = result?.recurringGiving || {};
    const pricing = result?.pricing || {};
    el.financeRecurringResult.className = "finance-result-card";
    const kicker = document.createElement("div");
    kicker.className = "finance-result-kicker";
    kicker.textContent = "Recurring setup ready";
    const heading = document.createElement("h3");
    heading.textContent = String(recurringGiving?.fundName || result?.fund?.name || "Recurring plan").trim() || "Recurring plan";
    const p1 = document.createElement("p");
    p1.textContent = `${financeRecurringFrequencyLabel(recurringGiving?.frequency)} starting ${formatDateOnly(recurringGiving?.billingDate || isoTodayLocal())}`;
    const p2 = createMetaLineNode(
      `Donation: ${formatMoney(recurringGiving?.donationAmount || pricing?.donationAmount || 0)} | Total charged: ${formatMoney(
        pricing?.totalCharged || recurringGiving?.grossAmount || 0
      )}`
    );
    el.financeRecurringResult.replaceChildren(kicker, heading, p1, p2);
    el.financeRecurringResultActions.classList.remove("hidden");
  }

  function renderFinanceGivingLinkResult() {
    if (!el.financeGivingLinkResult || !el.financeGivingLinkActions) return;
    const result = state.financeGivingLinkResult || null;
    if (!result?.shareUrl) {
      el.financeGivingLinkResult.className = "empty-state";
      el.financeGivingLinkResult.textContent = "The latest shareable link will appear here after you create one.";
      el.financeGivingLinkActions.classList.add("hidden");
      return;
    }

    const givingLink = result?.givingLink || {};
    const amountType = String(givingLink?.amountType || "FIXED").trim().toUpperCase();
    const amountLabel = amountType === "OPEN" ? "Open amount" : formatMoney(givingLink?.amountFixed || 0);
    el.financeGivingLinkResult.className = "finance-result-card";
    const kicker = document.createElement("div");
    kicker.className = "finance-result-kicker";
    kicker.textContent = "Giving link created";
    const heading = document.createElement("h3");
    heading.textContent = String(result?.fund?.name || "Giving link").trim() || "Giving link";
    const p1 = document.createElement("p");
    p1.textContent = `${amountLabel} | Expires ${formatDate(result?.givingLink?.expiresAt)}`;
    const p2 = createMetaLineNode(String(result?.shareUrl || "").trim());
    el.financeGivingLinkResult.replaceChildren(kicker, heading, p1, p2);
    el.financeGivingLinkActions.classList.remove("hidden");
  }

  function renderFinanceDonors(donorsData) {
    const donors = Array.isArray(donorsData?.donors) ? donorsData.donors : [];
    state.financeDonorRows = donors;
    state.financeDonorMeta = donorsData?.meta || { count: donors.length, returned: donors.length, limit: 12, offset: 0 };

    if (el.financeDonorsMeta) {
      if (donorsData?.unavailable) {
        el.financeDonorsMeta.textContent = donorsData?.error || "Donor records are unavailable right now.";
      } else {
        el.financeDonorsMeta.textContent = donors.length
          ? `${formatCount(Number(state.financeDonorMeta.count || donors.length))} active`
          : "0 active";
      }
    }

    if (el.financeDonorsBody) {
      if (!donors.length) {
        renderEmpty(
          el.financeDonorsBody,
          4,
          donorsData?.unavailable ? donorsData?.error || "Donor records are unavailable." : "No donor records found."
        );
      } else {
        renderRowsWithFragment(
          el.financeDonorsBody,
          donors.map((row) => {
            const tr = document.createElement("tr");
            const donorTd = document.createElement("td");
            const strong = document.createElement("strong");
            strong.textContent = row?.fullName || "Donor";
            const note = document.createElement("div");
            note.className = "table-note";
            note.textContent = formatContactLine(row?.email, row?.phone) || "No contact details";
            donorTd.append(strong, note);
            tr.appendChild(donorTd);
            const amountTd = document.createElement("td");
            amountTd.append(document.createTextNode(formatMoney(row?.totalGivenAmount || 0)));
            const gifts = document.createElement("div");
            gifts.className = "table-note";
            gifts.textContent = `${formatCount(row?.givingCount || 0)} gift(s)`;
            amountTd.appendChild(gifts);
            tr.appendChild(amountTd);
            tr.appendChild(createTableCell(labelizeToken(row?.lastSource || "Unknown")));
            tr.appendChild(createTableCell(formatDate(row?.lastGivenAt || row?.updatedAt)));
            return tr;
          })
        );
      }
    }
    updateFinanceDonorPager();
  }

  function renderFinanceExpenses(expenseData) {
    const expenses = Array.isArray(expenseData?.expenses) ? expenseData.expenses : [];
    state.financeExpenseRows = expenses;
    state.financeExpenseMeta = expenseData?.meta || { count: expenses.length, returned: expenses.length, limit: 8, offset: 0 };

    if (el.financeExpensesMeta) {
      if (expenseData?.unavailable) {
        el.financeExpensesMeta.textContent = expenseData?.error || "Expenses are unavailable right now.";
      } else {
        const count = Number(state.financeExpenseMeta.count || expenses.length || 0);
        el.financeExpensesMeta.textContent = count ? `${formatCount(count)} recorded` : "0 recorded";
      }
    }

    if (el.financeExpensesBody) {
      if (!expenses.length) {
        renderEmpty(
          el.financeExpensesBody,
          4,
          expenseData?.unavailable ? expenseData?.error || "Expenses are unavailable right now." : "No expenses recorded yet."
        );
      } else {
        renderRowsWithFragment(
          el.financeExpensesBody,
          expenses.map((row) => {
            const tr = document.createElement("tr");
            const payeeTd = document.createElement("td");
            const strong = document.createElement("strong");
            strong.textContent = row?.payee || row?.category || "Expense";
            const note = document.createElement("div");
            note.className = "table-note";
            note.textContent = [row?.category, row?.description].filter(Boolean).join(" · ") || "Manual expense";
            payeeTd.append(strong, note);
            tr.appendChild(payeeTd);
            tr.appendChild(createTableCell(formatMoney(row?.amount || 0)));
            tr.appendChild(createTableCell(labelizeToken(row?.source || "MANUAL")));
            tr.appendChild(createTableCell(formatDateOnly(row?.expenseDate || row?.createdAt)));
            return tr;
          })
        );
      }
    }
  }

  function renderFinanceRecurring(recurringData) {
    const rows = Array.isArray(recurringData?.recurringGivings) ? recurringData.recurringGivings : [];
    state.financeRecurringRows = rows;
    state.financeRecurringMeta = recurringData?.meta || { count: rows.length, returned: rows.length, limit: 12, offset: 0 };

    if (el.financeRecurringMeta) {
      if (recurringData?.unavailable) {
        el.financeRecurringMeta.textContent = recurringData?.error || "Recurring plans are unavailable right now.";
      } else {
        const scope = "These plans belong to your current admin account.";
        el.financeRecurringMeta.textContent = rows.length
          ? `${formatCount(rows.length)} recurring plan(s) loaded. ${scope}`
          : `No recurring plans yet. ${scope}`;
      }
    }

    if (el.financeRecurringBody) {
      if (!rows.length) {
        renderEmpty(
          el.financeRecurringBody,
          6,
          recurringData?.unavailable ? recurringData?.error || "Recurring plans are unavailable." : "No recurring plans yet."
        );
      } else {
        renderRowsWithFragment(
          el.financeRecurringBody,
          rows.map((row) => {
            const tr = document.createElement("tr");
            const status = String(row?.status || "").trim().toUpperCase() || "PENDING_SETUP";
            const canCancel = financeRecurringIsCancelable(status);
            const fundTd = document.createElement("td");
            fundTd.append(document.createTextNode(row?.fundName || "Fund"));
            const note = document.createElement("div");
            note.className = "table-note";
            note.textContent = row?.fundCode || "-";
            fundTd.appendChild(note);
            tr.appendChild(fundTd);
            tr.appendChild(createTableCell(financeRecurringFrequencyLabel(row?.frequency)));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(statusBadgeClass(status), status));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(formatDateOnly(row?.nextBillingDate || row?.billingDate)));
            tr.appendChild(createTableCell(formatMoney(row?.donationAmount || 0)));
            const actionsTd = document.createElement("td");
            actionsTd.className = "member-actions-cell";
            if (canCancel) {
              const wrap = document.createElement("div");
              wrap.className = "actions-cell";
              const button = document.createElement("button");
              button.className = "btn ghost";
              button.type = "button";
              button.dataset.financeRecurringAction = "cancel";
              button.dataset.id = String(row?.id || "");
              button.textContent = "Cancel";
              wrap.appendChild(button);
              actionsTd.appendChild(wrap);
            } else {
              const noAction = document.createElement("span");
              noAction.className = "table-note";
              noAction.textContent = "No action";
              actionsTd.appendChild(noAction);
            }
            tr.appendChild(actionsTd);
            return tr;
          })
        );
      }
    }
  }

  async function loadFinanceDonors() {
    renderSkeletonRows(el.financeDonorsBody, 4, 4);
    const data = await safeFinanceParityRequest(
      () =>
        apiRequest(
          "/api/admin/donors" +
            buildQuery({
              limit: state.financeDonorFilters.limit || 12,
              offset: state.financeDonorFilters.offset || 0,
              search: state.financeDonorFilters.search,
              source: state.financeDonorFilters.source,
            })
        ),
      { donors: [], meta: { count: 0, returned: 0, limit: 12, offset: 0 } }
    );
    renderFinanceDonors(data);
    return data;
  }

  async function loadFinanceExpenses() {
    renderSkeletonRows(el.financeExpensesBody, 4, 4);
    const data = await safeFinanceParityRequest(
      () => apiRequest("/api/admin/expenses" + buildQuery({ limit: 8, offset: 0 })),
      { expenses: [], meta: { count: 0, returned: 0, limit: 8, offset: 0 } }
    );
    renderFinanceExpenses(data);
    return data;
  }

  function resolveFundInput(value) {
    const needle = String(value || "").trim().toLowerCase();
    if (!needle) return null;
    return (
      state.funds.find((row) => {
        const id = String(row?.id || "").trim().toLowerCase();
        const code = String(row?.code || "").trim().toLowerCase();
        const name = String(row?.name || "").trim().toLowerCase();
        return needle === id || needle === code || needle === name || `${code} ${name}`.trim() === needle;
      }) || null
    );
  }

  function normalizeStatementMatchText(value) {
    return String(value || "")
      .trim()
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, " ")
      .replace(/\s+/g, " ")
      .trim();
  }

  function matchStatementFundFromDescription(description) {
    const haystack = normalizeStatementMatchText(description);
    if (!haystack) return null;
    const haystackPadded = ` ${haystack} `;
    const candidates = state.funds
      .filter((fund) => fund?.id && fund.active !== false)
      .map((fund) => {
        const code = normalizeStatementMatchText(fund.code);
        const name = normalizeStatementMatchText(fund.name);
        let score = 0;
        if (code && haystackPadded.includes(` ${code} `)) score = Math.max(score, 120 + code.length);
        if (name && haystack.includes(name)) score = Math.max(score, 90 + name.length);
        const nameTokens = name.split(" ").filter((token) => token.length >= 4);
        const tokenHits = nameTokens.filter((token) => haystackPadded.includes(` ${token} `)).length;
        if (tokenHits) score = Math.max(score, 40 + tokenHits * 10 + nameTokens.join("").length);
        return { fund, score };
      })
      .filter((item) => item.score > 0)
      .sort((a, b) => b.score - a.score);
    return candidates[0]?.fund || null;
  }

  function deriveStatementExpenseCategory(description) {
    const text = normalizeStatementMatchText(description);
    if (!text) return "Bank statement";
    if (/\b(bank charge|bank fee|service fee|monthly fee|fees?|charges?)\b/.test(text)) return "Bank fees";
    if (/\b(electricity|water|municipal|municipality|utility|utilities|rates)\b/.test(text)) return "Utilities";
    if (/\b(rent|lease|property)\b/.test(text)) return "Rent";
    if (/\b(salary|wage|payroll|stipend|honorarium)\b/.test(text)) return "Payroll";
    if (/\b(refund|reversal|reversed|chargeback)\b/.test(text)) return "Refunds";
    if (/\b(transfer|eft|inter account|internal)\b/.test(text)) return "Transfers";
    if (/\b(subscription|software|domain|hosting|license|licence)\b/.test(text)) return "Subscriptions";
    if (/\b(grocery|supplies|stationery|cleaning|equipment)\b/.test(text)) return "Supplies";
    return "Bank statement";
  }

  function isPaystackStatementSettlement(description, reference) {
    const text = normalizeStatementMatchText([description, reference].filter(Boolean).join(" "));
    if (!text) return false;
    return /\b(paystack|pay stack|pstk|settlement|churpay pty ltd|churpay pty|churpay)\b/.test(text);
  }

  function defaultStatementIncomeFund() {
    const activeFunds = state.funds.filter((fund) => fund?.id && fund.active !== false);
    return (
      activeFunds.find((fund) => normalizeStatementMatchText(fund.name) === "general offering") ||
      activeFunds.find((fund) => normalizeStatementMatchText(fund.code) === "general") ||
      activeFunds.find((fund) => normalizeStatementMatchText(fund.name).includes("offering")) ||
      activeFunds.find((fund) => normalizeStatementMatchText(fund.name).includes("tithe")) ||
      activeFunds[0] ||
      null
    );
  }

  function annotateStatementRows(rows, fallbackFund = null) {
    return rows.map((row) => {
      const description = row?.description || row?.reference || "";
      const isIncome = Number(row?.incomeAmount || 0) > 0;
      const isExpense = Number(row?.expenseAmount || 0) > 0;
      const isPaystackSettlement = isIncome && isPaystackStatementSettlement(row?.description, row?.reference);
      const matchedFund = isIncome ? matchStatementFundFromDescription(description) : null;
      const fund = matchedFund || (isIncome ? fallbackFund : null);
      return {
        ...row,
        ...(isPaystackSettlement ? { skipImport: true, skipReason: "PAYSTACK_SETTLEMENT" } : {}),
        ...(fund?.id ? { fundId: fund.id, fundName: fund.name || fund.code || "Fund" } : {}),
        ...(isExpense ? { expenseCategory: deriveStatementExpenseCategory(description) } : {}),
      };
    });
  }

  async function refreshFinanceAndTransactions() {
    await Promise.all([loadFinanceWorkspace(), loadTransactions(), loadDashboard()]);
  }

  async function recordManualDonation() {
    await loadFunds();
    if (!state.funds.length) {
      toast("Create a fund first before recording a donation.", "error");
      return;
    }

    const modeRaw = await promptAction({
      title: "Record donation",
      body: "Choose the donation mode: anonymous, unattributed, or named.",
      label: "Donation mode",
      placeholder: "anonymous",
      value: "anonymous",
      okLabel: "Next",
    });
    if (modeRaw === null) return;
    const donorMode = String(modeRaw || "").trim().toUpperCase();
    if (!["ANONYMOUS", "UNATTRIBUTED", "NAMED"].includes(donorMode)) {
      toast("Use anonymous, unattributed, or named.", "error");
      return;
    }

    let donorName = "";
    if (donorMode === "NAMED") {
      donorName = String(
        (await promptAction({
          title: "Donor name",
          body: "Enter the giver's full name.",
          label: "Donor name",
          placeholder: "Sphesihle Zulu",
          okLabel: "Next",
        })) || ""
      ).trim();
      if (!donorName) {
        toast("Donor name is required for named donations.", "error");
        return;
      }
    }

    const fundHint = state.funds
      .slice(0, 6)
      .map((row) => row?.code || row?.name || "")
      .filter(Boolean)
      .join(", ");
    const fundValue = await promptAction({
      title: "Which fund?",
      body: fundHint ? `Enter the fund code or name. Available: ${fundHint}` : "Enter the fund code or name.",
      label: "Fund",
      placeholder: "TITHE",
      value: state.funds[0]?.code || state.funds[0]?.name || "",
      okLabel: "Next",
    });
    if (fundValue === null) return;
    const fund = resolveFundInput(fundValue);
    if (!fund?.id) {
      toast("We couldn't match that fund. Use a fund code or exact fund name.", "error");
      return;
    }

    const amountRaw = await promptAction({
      title: "Donation amount",
      body: "Enter the amount received.",
      label: "Amount",
      placeholder: "500",
      inputType: "number",
      okLabel: "Next",
    });
    if (amountRaw === null) return;
    const amount = Number(amountRaw || 0);
    if (!Number.isFinite(amount) || amount <= 0) {
      toast("Enter an amount greater than zero.", "error");
      return;
    }

    const noteValue = await promptAction({
      title: "Optional note",
      body: "Add a note or leave it blank.",
      label: "Note",
      placeholder: "Sunday cash total",
      okLabel: "Record donation",
    });
    if (noteValue === null) return;

    await apiRequest("/api/admin/manual-donations", {
      method: "POST",
      body: {
        fundId: fund.id,
        amount,
        donorMode,
        ...(donorName ? { donorName } : {}),
        ...(String(noteValue || "").trim() ? { notes: String(noteValue || "").trim() } : {}),
      },
    });
    toast("Donation recorded.", "success");
    await refreshFinanceAndTransactions();
  }

  async function recordExpense() {
    const payee = await promptAction({
      title: "Record expense",
      body: "Who was paid or what is this expense for?",
      label: "Payee or category",
      placeholder: "Electricity / Municipality",
      okLabel: "Next",
    });
    if (payee === null) return;
    const payeeText = String(payee || "").trim();
    if (!payeeText) {
      toast("Add a payee or category.", "error");
      return;
    }

    const amountRaw = await promptAction({
      title: "Expense amount",
      body: "Enter the amount spent.",
      label: "Amount",
      placeholder: "1250",
      inputType: "number",
      okLabel: "Next",
    });
    if (amountRaw === null) return;
    const amount = Number(amountRaw || 0);
    if (!Number.isFinite(amount) || amount <= 0) {
      toast("Enter an amount greater than zero.", "error");
      return;
    }

    const details = await promptAction({
      title: "Optional description",
      body: "Add a short description or leave it blank.",
      label: "Description",
      placeholder: "April utilities payment",
      okLabel: "Record expense",
    });
    if (details === null) return;

    await apiRequest("/api/admin/expenses", {
      method: "POST",
      body: {
        payee: payeeText,
        description: String(details || "").trim(),
        amount,
      },
    });
    toast("Expense recorded.", "success");
    await refreshFinanceAndTransactions();
  }

  async function importStatementFile(file) {
    await loadFunds();
    if (!file) return;
    if (!state.funds.length) {
      toast("Create a fund first before importing statement income.", "error");
      return;
    }

    const text = await readFileAsText(file);
    const parsed = parseStatementCsv(text);
    if (!parsed.rows.length) {
      throw new Error("No usable income or expense rows were found in that CSV.");
    }

    const fallbackFund = defaultStatementIncomeFund();
    let annotatedRows = annotateStatementRows(parsed.rows, fallbackFund);
    const paystackSettlementCount = annotatedRows.filter((row) => row.skipReason === "PAYSTACK_SETTLEMENT").length;
    const unmatchedIncomeCount = annotatedRows.filter((row) => Number(row.incomeAmount || 0) > 0 && !row.fundId).length;
    if (unmatchedIncomeCount > 0) {
      throw new Error("We could not choose a fallback fund for unmatched income. Create an active General Offering fund and try again.");
    }
    const matchedFundNames = Array.from(
      new Set(annotatedRows.filter((row) => Number(row.incomeAmount || 0) > 0 && !row.skipImport && row.fundName).map((row) => row.fundName))
    );
    const donationMode = "UNATTRIBUTED";

    const confirmed = await confirmAction({
      title: "Import bank statement",
      body: `We found ${formatCount(parsed.incomeCount)} money-in row(s) totalling ${formatMoney(parsed.incomeTotal)} and ${formatCount(parsed.expenseCount)} money-out row(s) totalling ${formatMoney(parsed.expenseTotal)}. Direct bank income will be matched by description to ${matchedFundNames.length ? matchedFundNames.join(", ") : fallbackFund?.name || "General Offering"}. ${paystackSettlementCount ? `${formatCount(paystackSettlementCount)} Paystack settlement row(s) will be skipped because those gifts are already recorded by fund in ChurPay. ` : ""}Money out will be imported as expenses by description. Continue?`,
      okLabel: "Import statement",
      cancelLabel: "Cancel",
    });
    if (!confirmed) return;

    const result = await apiRequest("/api/admin/statement-imports", {
      method: "POST",
      body: {
        fundId: fallbackFund?.id || annotatedRows.find((row) => row.fundId)?.fundId || state.funds[0]?.id,
        donationMode,
        rows: annotatedRows,
      },
    });

    const summary = result?.summary || {};
    const importedIncome = Number(summary.importedIncomeCount || 0);
    const importedExpenses = Number(summary.importedExpenseCount || 0);
    const skipped = Number(summary.skippedCount || 0);
    toast(
      `Statement imported. ${formatCount(importedIncome)} income row(s) and ${formatCount(importedExpenses)} expense row(s) recorded${skipped ? `, ${formatCount(skipped)} skipped` : ""}.`,
      "success",
      5000
    );

    await Promise.all([refreshFinanceAndTransactions(), loadStatementSummary().catch(() => null)]);
  }

  async function loadFinanceRecurring() {
    renderSkeletonRows(el.financeRecurringBody, 6, 6);
    const data = await safeFinanceParityRequest(
      () => apiRequest("/api/recurring-givings" + buildQuery({ limit: 12, offset: 0 })),
      { recurringGivings: [], meta: { count: 0, returned: 0, limit: 12, offset: 0 } }
    );
    renderFinanceRecurring(data);
    return data;
  }

  async function openFinanceExternalUrl(url, emptyMessage, copiedMessage) {
    const value = String(url || "").trim();
    if (!value) {
      toast(emptyMessage || "Link is not available yet.", "error");
      return;
    }
    const popup = window.open(value, "_blank", "noopener,noreferrer");
    if (!popup) {
      await copyToClipboard(value, copiedMessage || "Link copied.");
    }
  }

  async function submitFinanceRecurring(event) {
    event.preventDefault();
    await loadFinanceFundOptions();

    const fundId = String(el.financeRecurringFundSelect?.value || "").trim();
    const amount = Number(el.financeRecurringAmountInput?.value || 0);
    const frequency = String(el.financeRecurringFrequencySelect?.value || "").trim().toLowerCase();
    const billingDate = String(el.financeRecurringBillingDateInput?.value || isoTodayLocal()).trim();
    const cyclesRaw = String(el.financeRecurringCyclesInput?.value || "0").trim();
    const cycles = cyclesRaw === "" ? 0 : Number(cyclesRaw);
    const notes = String(el.financeRecurringNotesInput?.value || "").trim();

    if (!fundId) {
      toast("Select a fund first.", "error");
      return;
    }
    if (!Number.isFinite(amount) || amount <= 0) {
      toast("Enter an amount greater than zero.", "error");
      return;
    }
    if (!frequency) {
      toast("Select a recurring frequency.", "error");
      return;
    }
    if (!billingDate) {
      toast("Billing date is required.", "error");
      return;
    }
    if (!Number.isInteger(cycles) || cycles < 0) {
      toast("Cycles must be a whole number zero or greater.", "error");
      return;
    }

    const submitter = event.submitter || el.financeRecurringSubmitBtn || null;
    setBusy(submitter, true, "Starting...", "Start recurring setup");
    try {
      const data = await safeOptionalCapabilityAction(
        () =>
          apiRequest("/api/recurring-givings", {
            method: "POST",
            body: {
              fundId,
              amount,
              frequency,
              billingDate,
              cycles,
              ...(notes ? { notes } : {}),
            },
          }),
        "Recurring giving is unavailable on this deploy right now."
      );
      if (data?.unavailable) {
        state.financeRecurringResult = null;
        renderFinanceRecurringResult();
        toast(data?.error || "Recurring giving is unavailable on this deploy right now.", "info", 4200);
        await loadFinanceRecurring();
        return;
      }
      const payload = data?.data || data || {};
      const fund = state.funds.find((row) => String(row?.id || "") === fundId) || null;
      state.financeRecurringResult = {
        recurringGiving: payload?.recurringGiving || null,
        setupPaymentIntentId: payload?.setupPaymentIntentId || null,
        mPaymentId: payload?.mPaymentId || null,
        checkoutUrl: String(payload?.checkoutUrl || "").trim(),
        pricing: payload?.pricing || null,
        fund,
      };
      renderFinanceRecurringResult();
      await loadFinanceRecurring();
      toast("Recurring setup created. Finish the checkout to activate it.", "success", 4200);
      if (payload?.checkoutUrl) {
        await openFinanceExternalUrl(payload.checkoutUrl, "Checkout link is not available yet.", "Checkout link copied.");
      }
    } finally {
      setBusy(submitter, false, "Starting...", "Start recurring setup");
    }
  }

  async function handleFinanceRecurringAction(event) {
    const origin = event.target;
    if (!(origin instanceof Element)) return;
    const button = origin.closest("[data-finance-recurring-action]");
    if (!(button instanceof HTMLButtonElement)) return;
    const action = String(button.getAttribute("data-finance-recurring-action") || "").trim();
    const recurringId = String(button.getAttribute("data-id") || "").trim();
    if (action !== "cancel" || !recurringId) return;

    const current = state.financeRecurringRows.find((row) => String(row?.id || "") === recurringId) || null;
    const confirmed = await confirmAction({
      title: "Cancel recurring plan",
      body: `Cancel ${current?.fundName || "this recurring plan"} for your current admin account?`,
      okLabel: "Cancel plan",
    });
    if (!confirmed) return;

    setBusy(button, true, "Cancelling...", "Cancel");
    try {
      const data = await safeOptionalCapabilityAction(
        () =>
          apiRequest(`/api/recurring-givings/${encodeURIComponent(recurringId)}/cancel`, {
            method: "POST",
          }),
        "Recurring plan actions are unavailable on this deploy right now."
      );
      if (data?.unavailable) {
        state.financeRecurringResult = null;
        renderFinanceRecurringResult();
        toast(data?.error || "Recurring plan actions are unavailable on this deploy right now.", "info", 4200);
        await loadFinanceRecurring();
        return;
      }
      toast(data?.alreadyCancelled ? "Recurring plan was already cancelled." : "Recurring plan cancelled.", data?.alreadyCancelled ? "info" : "success");
      await loadFinanceRecurring();
    } finally {
      setBusy(button, false, "Cancelling...", "Cancel");
    }
  }

  async function submitFinanceGivingLink(event) {
    event.preventDefault();
    await loadFinanceFundOptions();

    const fundId = String(el.financeGivingLinkFundSelect?.value || "").trim();
    const amountType = String(el.financeGivingLinkAmountTypeSelect?.value || "FIXED").trim().toUpperCase();
    const amountFixed = Number(el.financeGivingLinkAmountFixedInput?.value || 0);
    const expiresInHours = Number(el.financeGivingLinkExpiresInput?.value || 48);
    const maxUses = Number(el.financeGivingLinkMaxUsesInput?.value || 1);
    const message = String(el.financeGivingLinkMessageInput?.value || "").trim();

    if (!fundId) {
      toast("Select a fund first.", "error");
      return;
    }
    if (amountType !== "OPEN" && (!Number.isFinite(amountFixed) || amountFixed <= 0)) {
      toast("Fixed links need an amount greater than zero.", "error");
      return;
    }
    if (!Number.isFinite(expiresInHours) || expiresInHours <= 0) {
      toast("Expires in hours must be greater than zero.", "error");
      return;
    }
    if (!Number.isFinite(maxUses) || maxUses <= 0) {
      toast("Max uses must be greater than zero.", "error");
      return;
    }

    const submitter = event.submitter || el.financeGivingLinkSubmitBtn || null;
    setBusy(submitter, true, "Creating...", "Create giving link");
    try {
      const data = await safeOptionalCapabilityAction(
        () =>
          apiRequest("/api/giving-links", {
            method: "POST",
            body: {
              fundId,
              amountType,
              ...(amountType === "OPEN" ? {} : { amountFixed }),
              ...(message ? { message } : {}),
              expiresInHours,
              maxUses,
            },
          }),
        "Giving links are unavailable on this deploy right now."
      );
      if (data?.unavailable) {
        state.financeGivingLinkResult = null;
        renderFinanceGivingLinkResult();
        toast(data?.error || "Giving links are unavailable on this deploy right now.", "info", 4200);
        return;
      }
      const payload = data?.data || data || {};
      const fund = payload?.fund || state.funds.find((row) => String(row?.id || "") === fundId) || null;
      state.financeGivingLinkResult = {
        givingLink: payload?.givingLink || null,
        shareUrl: String(payload?.shareUrl || "").trim(),
        fund,
      };
      renderFinanceGivingLinkResult();
      toast("Giving link created.", "success");
    } finally {
      setBusy(submitter, false, "Creating...", "Create giving link");
    }
  }

  function renderPaystackSetupStatus(paystackStatus) {
    state.paystackStatus = paystackStatus || null;
    const bankCandidates = Array.isArray(paystackStatus?.bankAccountCandidates) ? paystackStatus.bankAccountCandidates : [];
    const primaryBankCandidate = bankCandidates.find((item) => item?.isPrimary) || bankCandidates[0] || null;
    const paystackConnected = !!paystackStatus?.connected;
    const accountLast4 = paystackStatus?.accountLast4 || primaryBankCandidate?.accountLast4 || "";
    const accountName = paystackStatus?.accountName || "";
    const businessName = String(state.church?.name || state.profile?.churchName || "").trim();
    const businessNameNote = businessName ? ` Business name: ${businessName}.` : "";
    const splitNote = " Churpay fee is R2.50 + 0.75% per gift; the church subaccount receives the donation amount.";

    if (el.paystackSetupBadge) {
      el.paystackSetupBadge.className = paystackConnected ? "badge active" : "badge inactive";
      el.paystackSetupBadge.textContent = paystackConnected ? "Connected" : "Not connected";
    }
    if (el.paystackSetupMeta) {
      el.paystackSetupMeta.textContent = paystackConnected
        ? `Paystack is connected${accountLast4 ? ` · account ending ${accountLast4}` : ""}.${businessNameNote}${splitNote}`
        : bankCandidates.length
          ? `Use the saved onboarding bank details or enter the Paystack bank code and account number below.${businessNameNote}${splitNote}`
          : `Enter the church settlement bank details below, verify the account name, then connect Paystack.${businessNameNote}${splitNote}`;
    }
    if (el.paystackAccountNameText) {
      el.paystackAccountNameText.textContent = accountName || "Not verified yet";
    }
    if (el.paystackPaymentMethodsText) {
      const methods = paystackStatus?.paymentMethods || {};
      const labels = [
        methods.card ? "Card" : null,
        methods.applePay ? "Apple Pay" : null,
        methods.googlePay ? "Google Pay via card" : null,
        methods.capitecPay ? "Capitec Pay" : null,
        methods.eft ? "EFT" : null,
        methods.bankTransfer ? "Bank transfer" : null,
        methods.scanToPay ? "Scan to Pay" : null,
        methods.snapScan ? "SnapScan" : null,
      ].filter(Boolean);
      const savedCardReady = paystackStatus?.capabilities?.savedCards === true;
      el.paystackPaymentMethodsText.textContent = labels.length
        ? `${labels.join(" · ")}${savedCardReady ? " · saved cards ready" : ""}`
        : "Paystack controls which enabled methods appear at checkout";
    }
    if (el.paystackBankCodeInput && !el.paystackBankCodeInput.value) {
      const settlementBank = String(paystackStatus?.settlementBank || "").trim();
      if (settlementBank) {
        el.paystackBankCodeInput.value = settlementBank;
      } else if (primaryBankCandidate?.bankName) {
        el.paystackBankCodeInput.placeholder = `Paystack code for ${primaryBankCandidate.bankName}`;
      }
    }
    if (el.paystackAccountNumberInput && !el.paystackAccountNumberInput.value && primaryBankCandidate?.accountLast4) {
      el.paystackAccountNumberInput.placeholder = `Account ending ${primaryBankCandidate.accountLast4}`;
    }
    if (el.savePaystackSubaccountBtn) {
      el.savePaystackSubaccountBtn.textContent = paystackConnected ? "Reconnect Paystack" : "Connect Paystack";
    }
    if (el.disconnectPaystackBtn) {
      el.disconnectPaystackBtn.disabled = !paystackConnected;
    }

    return { bankCandidates, primaryBankCandidate, paystackConnected };
  }

  function renderFinanceWorkspace(growthData, recentData, paystackStatus) {
    const overview = growthData?.overview || {};
    const labels = growthData?.labels || {};
    const weeklyTrend = Array.isArray(growthData?.weeklyTrend) ? growthData.weeklyTrend : [];
    const monthlyTrend = Array.isArray(growthData?.monthlyTrend) ? growthData.monthlyTrend : [];
    const recentRows = Array.isArray(recentData?.transactions) ? recentData.transactions : [];

    if (el.financeWeeksSelect) el.financeWeeksSelect.value = String(state.financeWeeks || 12);
    if (el.financeTodayAmount) el.financeTodayAmount.textContent = formatMoney(calculateDashboardStats().todayTotal || 0);
    if (el.financeThisMonthAmount) el.financeThisMonthAmount.textContent = formatMoney(overview.thisMonthAmount || 0);
    if (el.financePreviousMonthAmount) el.financePreviousMonthAmount.textContent = formatMoney(overview.previousMonthAmount || 0);
    if (el.financeThisMonthDonors) el.financeThisMonthDonors.textContent = formatCount(overview.thisMonthDonors || 0);
    if (el.financeThisMonthTransactions) {
      el.financeThisMonthTransactions.textContent = formatCount(overview.thisMonthTransactions || 0);
    }
    if (el.financeThisMonthExpenses) {
      el.financeThisMonthExpenses.textContent = formatMoney(overview.thisMonthExpenses || 0);
    }
    if (el.financeThisMonthNet) {
      el.financeThisMonthNet.textContent = formatMoney(overview.thisMonthNet || 0);
    }

    if (el.financeAmountChange) {
      el.financeAmountChange.textContent = financeSummaryText(
        overview.thisMonthAmount,
        overview.previousMonthAmount,
        overview.amountChangePct,
        labels.previousMonth
      );
    }
    if (el.financeDonorChange) {
      el.financeDonorChange.textContent = financeSummaryText(
        overview.thisMonthDonors,
        overview.previousMonthDonors,
        overview.donorChangePct,
        labels.previousMonth
      );
    }
    if (el.financeTransactionChange) {
      el.financeTransactionChange.textContent = financeSummaryText(
        overview.thisMonthTransactions,
        overview.previousMonthTransactions,
        overview.transactionChangePct,
        labels.previousMonth
      );
    }
    if (el.financeExpenseChange) {
      el.financeExpenseChange.textContent = financeSummaryText(
        overview.thisMonthExpenses,
        overview.previousMonthExpenses,
        overview.expenseChangePct,
        labels.previousMonth
      );
    }
    if (el.financeNetChange) {
      el.financeNetChange.textContent = financeSummaryText(
        overview.thisMonthNet,
        overview.previousMonthNet,
        overview.netChangePct,
        labels.previousMonth
      );
    }

    if (el.financeRecurringGross) {
      const recurringCount = Number(overview.activeRecurringCount || 0);
      const recurringAmount = formatMoney(overview.monthlyRecurringGross || 0);
      el.financeRecurringGross.textContent = recurringCount
        ? `Recurring monthly: ${recurringAmount} across ${formatCount(recurringCount)} active plan${
            recurringCount === 1 ? "" : "s"
          }.`
        : `Recurring monthly: ${recurringAmount}.`;
    }
    renderFinanceReconcileStrip(overview);
    renderFinanceMonthlyGraph(monthlyTrend, overview);

    if (el.financeWeeklyTrendBody) {
      if (!monthlyTrend.length && !weeklyTrend.length) {
        renderEmpty(
          el.financeWeeklyTrendBody,
          4,
          growthData?.unavailable
            ? growthData?.error || "Finance analytics are not available right now."
            : "No monthly finance trend yet."
        );
      } else {
        const tableRows = monthlyTrend.length ? monthlyTrend : [];
        renderRowsWithFragment(
          el.financeWeeklyTrendBody,
          tableRows.map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(formatMonthLabel(row.monthStart)));
            tr.appendChild(createTableCell(formatMoney(row.income || 0)));
            tr.appendChild(createTableCell(formatMoney(row.expenses || 0)));
            tr.appendChild(createTableCell(formatMoney(row.net || 0)));
            return tr;
          })
        );
      }
    }

    if (el.financeRecentBody) {
      const recentVisible = recentRows
        .filter((row) => {
          const status = parseTransactionStatus(row);
          return isVisibleFinanceTransactionStatus(status);
        })
        .slice(0, 8);
      if (!recentVisible.length) {
        renderEmpty(
          el.financeRecentBody,
          4,
          recentData?.unavailable
            ? recentData?.error || "Recent giving records are unavailable right now."
            : "No recent giving records yet."
        );
      } else {
        renderRowsWithFragment(
          el.financeRecentBody,
          recentVisible.map((row) => {
            const tr = document.createElement("tr");
            const status = parseTransactionStatus(row);
            const refTd = document.createElement("td");
            const refStrong = document.createElement("strong");
            refStrong.textContent = row.reference || "-";
            const refNote = document.createElement("div");
            refNote.className = "table-note";
            refNote.textContent = [displayTransactionProvider(row), row.fundName || ""].filter(Boolean).join(" · ");
            refTd.append(refStrong, refNote);
            tr.appendChild(refTd);
            tr.appendChild(createTableCell(formatMoney(row.amount || 0)));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(statusBadgeClass(status), status));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(formatDate(row.createdAt || row.created_at)));
            return tr;
          })
        );
      }
    }

    const { bankCandidates, primaryBankCandidate } = renderPaystackSetupStatus(paystackStatus || {});

    if (el.financeMeta) {
      const paystackNote = paystackStatus?.connected
        ? `Paystack connected${paystackStatus?.accountLast4 ? ` · account ending ${paystackStatus.accountLast4}` : ""}.`
        : bankCandidates.length
          ? `Paystack not connected yet · ${bankCandidates.length} saved bank account${bankCandidates.length === 1 ? "" : "s"} from onboarding${primaryBankCandidate?.accountLast4 ? ` · primary ending ${primaryBankCandidate.accountLast4}` : ""}.`
          : "Paystack not connected yet · add church bank details before connecting.";
      el.financeMeta.textContent =
        `Reconcile Paystack, cash, anonymous giving, expenses, donors, and statements from one finance workspace. ${paystackNote}`;
    }
    if (el.financeTrendCount) {
      el.financeTrendCount.textContent = "Last 12 months";
    }
  }

  function readPaystackSetupPayload() {
    return {
      bankCode: String(el.paystackBankCodeInput?.value || "").trim(),
      accountNumber: String(el.paystackAccountNumberInput?.value || "").replace(/\s+/g, "").trim(),
      businessName: String(state.church?.name || state.profile?.churchName || "").trim(),
    };
  }

  function openPaystackSetupFromFinance() {
    if (!el.paystackSetupCard) return;
    el.paystackSetupCard.scrollIntoView({ behavior: "smooth", block: "center" });
    window.setTimeout(() => {
      if (el.paystackBankCodeInput && !el.paystackBankCodeInput.value) {
        el.paystackBankCodeInput.focus();
      } else if (el.paystackAccountNumberInput && !el.paystackAccountNumberInput.value) {
        el.paystackAccountNumberInput.focus();
      }
    }, 280);
  }

  async function verifyPaystackAccountFromFinance() {
    const payload = readPaystackSetupPayload();
    if (!payload.bankCode || !payload.accountNumber) {
      toast("Enter the Paystack bank code and account number first.", "error");
      return;
    }
    try {
      setBusy(el.verifyPaystackAccountBtn, true, "Verifying...", "Verify account");
      const data = await apiRequest("/api/churches/paystack/resolve-account", {
        method: "POST",
        body: payload,
      });
      const accountName = data?.account?.accountName || data?.accountName || "";
      if (el.paystackAccountNameText) {
        el.paystackAccountNameText.textContent = accountName || "Verified";
      }
      toast(accountName ? `Verified: ${accountName}` : "Paystack account verified", "success");
    } catch (err) {
      toast(err.message || "Could not verify Paystack account", "error");
    } finally {
      setBusy(el.verifyPaystackAccountBtn, false, "Verifying...", "Verify account");
    }
  }

  async function connectPaystackFromFinance() {
    let shouldRefreshFinance = false;
    const payload = readPaystackSetupPayload();
    try {
      setBusy(el.savePaystackSubaccountBtn, true, "Connecting...", "Connect Paystack");
      const body =
        payload.bankCode && payload.accountNumber
          ? { settlementBank: payload.bankCode, accountNumber: payload.accountNumber }
          : {};
      if (payload.businessName) body.businessName = payload.businessName;
      const data = await apiRequest("/api/churches/paystack/connect", { method: "POST", body });
      const subaccountCode = data?.subaccountCode || data?.subaccount?.subaccountCode || "";
      toast(subaccountCode ? `Paystack connected: ${subaccountCode}` : "Paystack connected", "success");
      shouldRefreshFinance = true;
    } catch (err) {
      const code = err?.payload?.code || err?.payload?.errorCode || "";
      if (code === "PAYSTACK_BANK_DETAILS_REQUIRED") {
        toast("Add church bank details before connecting Paystack.", "error");
      } else if (code === "PAYSTACK_CURRENCY_UNSUPPORTED") {
        toast("This Paystack account is not enabled for ZAR subaccount splits yet.", "error");
      } else {
        toast(err.message || "Could not connect Paystack", "error");
      }
    } finally {
      setBusy(el.savePaystackSubaccountBtn, false, "Connecting...", "Connect Paystack");
      if (shouldRefreshFinance) {
        await loadFinanceWorkspace();
      }
    }
  }

  async function disconnectPaystackFromFinance() {
    if (!(await confirmAction({
      title: "Disconnect Paystack?",
      body: "This will stop this church from using its Paystack subaccount until it is reconnected.",
      okLabel: "Disconnect",
    }))) {
      return;
    }
    try {
      setBusy(el.disconnectPaystackBtn, true, "Disconnecting...", "Disconnect");
      await apiRequest("/api/churches/paystack/disconnect", { method: "POST", body: {} });
      toast("Paystack disconnected", "success");
      await loadFinanceWorkspace();
    } catch (err) {
      toast(err.message || "Could not disconnect Paystack", "error");
    } finally {
      setBusy(el.disconnectPaystackBtn, false, "Disconnecting...", "Disconnect");
    }
  }

  async function loadFinanceWorkspace() {
    if (el.financeMeta) el.financeMeta.textContent = "Loading finance overview...";
    if (el.financeMonthlyGraph) {
      const loading = document.createElement("div");
      loading.className = "empty-state finance-monthly-empty";
      loading.textContent = "Reading statement months...";
      el.financeMonthlyGraph.replaceChildren(loading);
    }
    if (el.financeProjectionMeta) el.financeProjectionMeta.textContent = "";
    renderSkeletonRows(el.financeWeeklyTrendBody, 3, 4);
    renderSkeletonRows(el.financeRecentBody, 4, 6);
    renderSkeletonRows(el.financeDonorsBody, 4, 4);
    renderSkeletonRows(el.financeExpensesBody, 4, 4);

    const [growthData, recentData, donorsData, expenseData, paystackStatus] = await Promise.all([
      safeWorkspaceRequest(
        () => apiRequest("/api/admin/reports/digital-growth" + buildQuery({ weeks: state.financeWeeks || 12 })),
        { overview: {}, labels: {}, weeklyTrend: [] }
      ),
      safeWorkspaceRequest(
        () => apiRequest("/api/admin/dashboard/transactions/recent" + buildQuery({ limit: 8, offset: 0 })),
        { transactions: [], meta: { count: 0, returned: 0, limit: 8, offset: 0 } }
      ),
      loadFinanceDonors(),
      loadFinanceExpenses(),
      safeWorkspaceRequest(
        () => apiRequest("/api/churches/paystack/status"),
        { connected: false, bankAccountCandidates: [] }
      ),
    ]);

    renderFinanceWorkspace(growthData, recentData, paystackStatus);
    renderFinanceDonors(donorsData);
    renderFinanceExpenses(expenseData);
  }

  async function loadTransactions() {
    renderSkeletonRows(el.transactionsBody, 9, 7);

    const query = txQueryFromFilters(state.txFilters);
    const data = await apiRequest("/api/admin/dashboard/transactions/recent" + buildQuery(query));
    const rows = (data && data.transactions) || [];
    const meta = (data && data.meta) || { count: rows.length, returned: rows.length, limit: query.limit, offset: query.offset };

    state.txRows = rows;
    state.txMeta = {
      count: Number(meta.count || rows.length),
      returned: Number(meta.returned || rows.length),
      limit: Number(meta.limit || query.limit),
      offset: Number(meta.offset || query.offset),
    };

    if (!rows.length) {
      renderEmpty(el.transactionsBody, 9, "No transactions match your filters.", "Clear filters", "clearTxFiltersBtn");
      window.setTimeout(() => {
        const node = $("clearTxFiltersBtn");
        if (node) node.addEventListener("click", resetTransactionFilters, { once: true });
      }, 0);
    } else {
      renderRowsWithFragment(
        el.transactionsBody,
        rows.map((tx) => {
          const tr = document.createElement("tr");
          const status = parseTransactionStatus(tx);
          const method = formatMethodDisplay(tx);
          const channel = formatChannelDisplay(tx);
          tr.appendChild(createTableCell(tx.reference || "-"));
          tr.appendChild(createTableCell(formatMoney(tx.amount)));
          const fundTd = document.createElement("td");
          fundTd.appendChild(createTransactionFundNode(tx));
          tr.appendChild(fundTd);
          tr.appendChild(createTableCell(formatPayerDisplay(tx)));
          tr.appendChild(createTableCell(method));
          tr.appendChild(createTableCell(channel));
          const statusTd = document.createElement("td");
          statusTd.appendChild(createBadgeNode(statusBadgeClass(status), status));
          tr.appendChild(statusTd);
          tr.appendChild(createTableCell(formatDate(tx.createdAt || tx.created_at)));
          const actionsTd = document.createElement("td");
          actionsTd.appendChild(createTransactionActionsNode(tx));
          tr.appendChild(actionsTd);
          return tr;
        })
      );
    }

    const page = Math.floor(state.txMeta.offset / Math.max(1, state.txMeta.limit)) + 1;
    const shownTo = state.txMeta.offset + state.txRows.length;
    if (state.txMeta.count === 0) {
      el.txMeta.textContent = "No transactions found for current filters.";
    } else {
      const fromLabel = state.txMeta.offset + 1;
      el.txMeta.textContent = `Showing ${fromLabel}-${shownTo} of ${state.txMeta.count} matching transactions`;
    }
    el.txPageLabel.textContent = `Page ${page}`;
    el.txPrevBtn.disabled = state.txMeta.offset <= 0;
    el.txNextBtn.disabled = state.txMeta.offset + state.txRows.length >= state.txMeta.count;
  }

  function isoTodayLocal() {
    const d = new Date();
    const yyyy = d.getFullYear();
    const mm = String(d.getMonth() + 1).padStart(2, "0");
    const dd = String(d.getDate()).padStart(2, "0");
    return `${yyyy}-${mm}-${dd}`;
  }

  function isoStartOfMonthLocal() {
    const d = new Date();
    const yyyy = d.getFullYear();
    const mm = String(d.getMonth() + 1).padStart(2, "0");
    return `${yyyy}-${mm}-01`;
  }

  function isoDateFromDate(date) {
    const d = date instanceof Date ? date : new Date(date);
    const yyyy = d.getFullYear();
    const mm = String(d.getMonth() + 1).padStart(2, "0");
    const dd = String(d.getDate()).padStart(2, "0");
    return `${yyyy}-${mm}-${dd}`;
  }

  function readStatementFiltersFromInputs() {
    state.statementFilters.from = el.statementFromInput ? (el.statementFromInput.value || "") : "";
    state.statementFilters.to = el.statementToInput ? (el.statementToInput.value || "") : "";
    state.statementFilters.allStatuses = !!(el.statementAllStatusesInput && el.statementAllStatusesInput.checked);
  }

  function statementQueryFromFilters(filters) {
    const q = {};
    if (filters?.from) q.from = filters.from;
    if (filters?.to) q.to = filters.to;
    if (filters?.allStatuses) q.allStatuses = "1";
    return q;
  }

  function renderStatementTables(payload) {
    const byFund = payload?.breakdown?.byFund || [];
    const byMethod = payload?.breakdown?.byMethod || [];
    const expenseByCategory = payload?.expenses?.byCategory || [];
    const expenseRows = payload?.expenses?.rows || [];

    if (el.statementByFundBody) {
      if (!byFund.length) {
        renderEmpty(el.statementByFundBody, 7, "No statement records for this period.");
      } else {
        renderRowsWithFragment(
          el.statementByFundBody,
          byFund.map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.fundName || row.fundCode || "-"));
            tr.appendChild(createTableCell(formatMoney(row.donationTotal)));
            tr.appendChild(createTableCell(formatMoney(row.feeTotal)));
            tr.appendChild(createTableCell(formatMoney(row.payfastFeeTotal)));
            tr.appendChild(createTableCell(formatMoney(row.netReceivedTotal)));
            tr.appendChild(createTableCell(formatMoney(row.totalCharged)));
            tr.appendChild(createTableCell(String(row.transactionCount || 0)));
            return tr;
          })
        );
      }
    }

    if (el.statementByMethodBody) {
      if (!byMethod.length) {
        renderEmpty(el.statementByMethodBody, 7, "No statement records for this period.");
      } else {
        renderRowsWithFragment(
          el.statementByMethodBody,
          byMethod.map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(String(row.provider || "-").toUpperCase()));
            tr.appendChild(createTableCell(formatMoney(row.donationTotal)));
            tr.appendChild(createTableCell(formatMoney(row.feeTotal)));
            tr.appendChild(createTableCell(formatMoney(row.payfastFeeTotal)));
            tr.appendChild(createTableCell(formatMoney(row.netReceivedTotal)));
            tr.appendChild(createTableCell(formatMoney(row.totalCharged)));
            tr.appendChild(createTableCell(String(row.transactionCount || 0)));
            return tr;
          })
        );
      }
    }

    if (el.statementExpenseByCategoryBody) {
      if (!expenseByCategory.length) {
        renderEmpty(el.statementExpenseByCategoryBody, 3, "No expenses recorded for this period.");
      } else {
        renderRowsWithFragment(
          el.statementExpenseByCategoryBody,
          expenseByCategory.map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.category || "Uncategorised"));
            tr.appendChild(createTableCell(formatMoney(row.amount || 0)));
            tr.appendChild(createTableCell(String(row.expenseCount || 0)));
            return tr;
          })
        );
      }
    }

    if (el.statementExpenseRowsBody) {
      if (!expenseRows.length) {
        renderEmpty(el.statementExpenseRowsBody, 4, "No expenses recorded for this period.");
      } else {
        renderRowsWithFragment(
          el.statementExpenseRowsBody,
          expenseRows.map((row) => {
            const tr = document.createElement("tr");
            const payeeTd = document.createElement("td");
            const strong = document.createElement("strong");
            strong.textContent = row?.payee || row?.category || "Expense";
            const note = document.createElement("div");
            note.className = "table-note";
            note.textContent = [row?.category, row?.description].filter(Boolean).join(" · ") || "Recorded expense";
            payeeTd.append(strong, note);
            tr.appendChild(payeeTd);
            tr.appendChild(createTableCell(formatMoney(row?.amount || 0)));
            tr.appendChild(createTableCell(labelizeToken(row?.source || "MANUAL")));
            tr.appendChild(createTableCell(formatDateOnly(row?.expenseDate || row?.createdAt)));
            return tr;
          })
        );
      }
    }
  }

  function buildStatementFeeNote(payload) {
    const summary = payload?.summary || {};
    const txCount = Number(summary.transactionCount || 0);
    if (txCount <= 0) return "";

    const feeTotal = Number(summary.feeTotal || 0);
    const payfastFeeTotal = Number(summary.payfastFeeTotal || 0);
    if (feeTotal > 0 || payfastFeeTotal > 0) return "";

    const byMethod = Array.isArray(payload?.breakdown?.byMethod) ? payload.breakdown.byMethod : [];
    const providers = byMethod
      .map((row) => String(row?.provider || "").trim().toLowerCase())
      .filter(Boolean);

    if (providers.length && providers.every((provider) => provider === "cash" || provider === "manual")) {
      return "This statement range contains cash/manual records only, so processing fees are R0.00.";
    }

    return "No processing fees were charged in this statement range.";
  }

  function renderStatementTicketsBreakdown(payload) {
    if (!el.statementTicketsSection) return;
    const byFund = Array.isArray(payload?.breakdown?.byFund) ? payload.breakdown.byFund : [];
    const ticketsRow = byFund.find((row) => {
      const code = String(row?.fundCode || "").trim().toLowerCase();
      const name = String(row?.fundName || "").trim().toLowerCase();
      return code === "tickets" || name === "tickets";
    });

    if (!ticketsRow) {
      el.statementTicketsSection.classList.add("hidden");
      return;
    }

    el.statementTicketsSection.classList.remove("hidden");
    if (el.statementTicketsMeta) {
      el.statementTicketsMeta.textContent = `${formatCount(ticketsRow.transactionCount || 0)} ticket payment(s) in this statement range.`;
    }
    if (el.statementTicketsDonationTotal) el.statementTicketsDonationTotal.textContent = formatMoney(ticketsRow.donationTotal || 0);
    if (el.statementTicketsFeeTotal) el.statementTicketsFeeTotal.textContent = formatMoney(ticketsRow.feeTotal || 0);
    if (el.statementTicketsPayfastFeeTotal) el.statementTicketsPayfastFeeTotal.textContent = formatMoney(ticketsRow.payfastFeeTotal || 0);
    if (el.statementTicketsNetReceivedTotal) el.statementTicketsNetReceivedTotal.textContent = formatMoney(ticketsRow.netReceivedTotal || 0);
    if (el.statementTicketsTotalCharged) el.statementTicketsTotalCharged.textContent = formatMoney(ticketsRow.totalCharged || 0);
    if (el.statementTicketsTxCount) el.statementTicketsTxCount.textContent = String(ticketsRow.transactionCount || 0);
  }

  async function loadStatementSummary() {
    if (el.statementMeta) el.statementMeta.textContent = "Loading statement...";
    if (el.statementTicketsSection) el.statementTicketsSection.classList.add("hidden");
    renderSkeletonRows(el.statementByFundBody, 7, 4);
    renderSkeletonRows(el.statementByMethodBody, 7, 4);
    renderSkeletonRows(el.statementExpenseByCategoryBody, 3, 4);
    renderSkeletonRows(el.statementExpenseRowsBody, 4, 4);

    readStatementFiltersFromInputs();
    const query = statementQueryFromFilters(state.statementFilters);
    const data = await apiRequest("/api/admin/statements/summary" + buildQuery(query));

    const summary = data?.summary || {};
    const expenseSummary = data?.expenses?.summary || {};
    if (el.statementDonationTotal) el.statementDonationTotal.textContent = formatMoney(summary.donationTotal || 0);
    if (el.statementFeeTotal) el.statementFeeTotal.textContent = formatMoney(summary.feeTotal || 0);
    if (el.statementPayfastFeeTotal) el.statementPayfastFeeTotal.textContent = formatMoney(summary.payfastFeeTotal || 0);
    if (el.statementNetReceivedTotal) el.statementNetReceivedTotal.textContent = formatMoney(summary.netReceivedTotal || 0);
    if (el.statementTotalCharged) el.statementTotalCharged.textContent = formatMoney(summary.totalCharged || 0);
    if (el.statementTxCount) el.statementTxCount.textContent = String(summary.transactionCount || 0);
    if (el.statementExpenseTotal) el.statementExpenseTotal.textContent = formatMoney(expenseSummary.expenseTotal || 0);
    if (el.statementNetAfterExpenses) el.statementNetAfterExpenses.textContent = formatMoney(expenseSummary.netAfterExpenses || 0);
    if (el.statementExpenseCount) el.statementExpenseCount.textContent = String(expenseSummary.expenseCount || 0);

    const meta = data?.meta || {};
    const fromLabel = meta.from || state.statementFilters.from || "-";
    const toLabel = meta.to || state.statementFilters.to || "-";
    const statusHint = meta.defaultStatuses
      ? `Finalized statuses: ${meta.defaultStatuses.join(", ")}`
      : (state.statementFilters.allStatuses ? "All statuses included" : "Status filter applied");
    const feeNote = buildStatementFeeNote(data);
    if (el.statementMeta) {
      el.statementMeta.textContent = feeNote
        ? `Period: ${fromLabel} to ${toLabel}. ${statusHint}. ${feeNote}`
        : `Period: ${fromLabel} to ${toLabel}. ${statusHint}.`;
    }
    if (el.statementExpensesMeta) {
      el.statementExpensesMeta.textContent = `${formatCount(expenseSummary.expenseCount || 0)} expense record(s) in this period.`;
    }

    renderStatementTables(data);
    renderStatementTicketsBreakdown(data);
  }

  async function downloadStatementCsv() {
    readStatementFiltersFromInputs();
    const query = statementQueryFromFilters(state.statementFilters);
    const res = await fetch("/api/admin/statements/export" + buildQuery(query), {
      headers: { Authorization: `Bearer ${state.token}` },
    });

    const csv = await res.text();
    if (!res.ok) {
      const json = parseJsonSafe(csv);
      throw new Error((json && json.error) || "Statement export failed");
    }

    const blob = new Blob([csv], { type: "text/csv;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    const from = state.statementFilters.from || "from";
    const to = state.statementFilters.to || "to";
    a.download = `statement-${from}-to-${to}.csv`;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }

  async function openStatementPrintView() {
    readStatementFiltersFromInputs();
    const query = statementQueryFromFilters(state.statementFilters);
    query.autoprint = 1;

    const res = await fetch("/api/admin/statements/print" + buildQuery(query), {
      headers: { Authorization: `Bearer ${state.token}`, Accept: "text/html" },
    });
    const html = await res.text();
    if (!res.ok) {
      const json = parseJsonSafe(html);
      throw new Error((json && json.error) || "Could not open printable statement");
    }

    const blob = new Blob([html], { type: "text/html;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const popup = window.open(url, "_blank", "noopener,noreferrer");
    if (!popup) {
      URL.revokeObjectURL(url);
      throw new Error("Popup blocked. Allow popups to open the printable statement.");
    }
    window.setTimeout(() => URL.revokeObjectURL(url), 60 * 1000);
  }

  async function exportTransactions() {
    const query = txQueryFromFilters(state.txFilters, 0);
    query.limit = Math.max(query.limit, 5000);
    delete query.offset;

    const res = await fetch("/api/admin/dashboard/transactions/export" + buildQuery(query), {
      headers: { Authorization: `Bearer ${state.token}` },
    });

    const csv = await res.text();
    if (!res.ok) {
      const json = parseJsonSafe(csv);
      throw new Error((json && json.error) || "Export failed");
    }

    const blob = new Blob([csv], { type: "text/csv;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `transactions-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}.csv`;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }

  async function createFund(payload) {
    return apiRequest("/api/funds", {
      method: "POST",
      body: payload,
    });
  }

  async function patchFund(fundId, payload) {
    return apiRequest(`/api/funds/${encodeURIComponent(fundId)}`, {
      method: "PATCH",
      body: payload,
    });
  }

  async function onCreateFundSubmit(event) {
    event.preventDefault();
    setBusy(el.createFundBtn, true, "Creating...", "Create fund");
    try {
      const name = (el.fundNameInput.value || "").trim();
      const code = (el.fundCodeInput.value || "").trim();
      const active = !!el.fundActiveInput.checked;
      if (!name) throw new Error("Fund name is required");

      await createFund({ name, code: code || undefined, active });
      el.fundNameInput.value = "";
      el.fundCodeInput.value = "";
      el.fundActiveInput.checked = true;
      await Promise.all([loadFunds(), loadTotals(), loadDashboardTransactions()]);
      renderDashboardStats();
      renderDashboardRecent();
      toast("Fund created.", "success");
    } catch (err) {
      if (err.status === 401) return; // apiRequest already triggered logout
      toast(err.message || "Could not create fund.", "error");
    } finally {
      setBusy(el.createFundBtn, false, "Creating...", "Create fund");
    }
  }

  async function onFundsAction(event) {
    const button = event.target.closest("button[data-action]");
    if (!button) return;

    if (!isChurchAdminRole(state.profile?.role)) {
      toast("Read-only access. Ask an admin to manage funds.", "info");
      return;
    }

    const action = button.getAttribute("data-action");
    const fundId = button.getAttribute("data-id");
    if (!action || !fundId) return;

    const fund = state.funds.find((f) => f.id === fundId);
    if (!fund) return;

    try {
      if (action === "rename") {
        const newName = await promptAction({
          title: "Rename fund",
          body: `Enter a new name for ${fund.name || "this fund"}.`,
          label: "Fund name",
          placeholder: "e.g. Building Fund",
          value: fund.name || "",
          okLabel: "Save",
          cancelLabel: "Cancel",
          okVariant: "primary",
          inputType: "text",
        });
        if (newName === null) return;
        const trimmed = String(newName || "").trim();
        if (!trimmed) return;
        await patchFund(fundId, { name: trimmed });
        toast("Fund renamed.", "success");
      }

      if (action === "toggle") {
        const nextActive = !fund.active;
        const confirmed = await confirmAction({
          title: nextActive ? "Enable fund" : "Disable fund",
          body: nextActive
            ? `Enable ${fund.name} and allow donations again?`
            : `Disable ${fund.name}? Donors will not see it in active funds.`,
          okLabel: nextActive ? "Enable" : "Disable",
        });
        if (!confirmed) return;
        await patchFund(fundId, { active: nextActive });
        toast(nextActive ? "Fund enabled." : "Fund disabled.", "success");
      }

      await Promise.all([loadFunds(), loadTotals()]);
    } catch (err) {
      toast(err.message || "Fund update failed.", "error");
    }
  }

  async function confirmCashGiving(paymentIntentId) {
    const id = String(paymentIntentId || "").trim();
    if (!id) return;

    const confirmed = await confirmAction({
      title: "Confirm cash record",
      body: "Confirm this cash giving record? This marks it as CONFIRMED for statements and reconciliation.",
      okLabel: "Confirm",
    });
    if (!confirmed) return;

    await apiRequest(`/api/admin/cash-givings/${encodeURIComponent(id)}/confirm`, { method: "POST", body: {} });
    toast("Cash record confirmed.", "success");
    await Promise.all([loadTotals(), loadDashboardTransactions(), loadTransactions()]);
  }

  async function rejectCashGiving(paymentIntentId) {
    const id = String(paymentIntentId || "").trim();
    if (!id) return;

    const note = await promptAction({
      title: "Reject cash record",
      body: "Add a short reason. This will be shown to the member.",
      label: "Reason",
      placeholder: "e.g. Amount doesn't match, missing proof, wrong fund…",
      value: "",
      okLabel: "Reject",
      cancelLabel: "Cancel",
      okVariant: "danger",
      inputType: "text",
    });
    if (note === null) return;
    const trimmed = String(note || "").trim();
    if (!trimmed) {
      toast("A reason is required to reject.", "error");
      return;
    }

    const confirmed = await confirmAction({
      title: "Reject cash record",
      body: "Reject this cash record? It will be marked as REJECTED.",
      okLabel: "Reject",
    });
    if (!confirmed) return;

    await apiRequest(`/api/admin/cash-givings/${encodeURIComponent(id)}/reject`, { method: "POST", body: { note: trimmed } });
    toast("Cash record rejected.", "success");
    await Promise.all([loadTotals(), loadDashboardTransactions(), loadTransactions()]);
  }

  async function onTransactionsAction(event) {
    const button = event.target.closest("button[data-action]");
    if (!button) return;

    const action = String(button.getAttribute("data-action") || "").trim();
    const id = String(button.getAttribute("data-id") || "").trim();
    if (!action || !id) return;

    try {
      if (action === "cash-confirm") {
        await confirmCashGiving(id);
      }
      if (action === "cash-reject") {
        await rejectCashGiving(id);
      }
    } catch (err) {
      toast(err?.message || "Action failed", "error");
    }
  }

  function renderQrCard(data) {
    if (!data) {
      state.qr = null;
      el.qrCard.className = "qr-card empty-state";
      const copy = document.createElement("p");
      copy.textContent = "Generate a QR code to start accepting donations quickly.";
      el.qrCard.replaceChildren(copy);
      el.qrPayloadValue.value = "";
      el.qrDeepLink.value = "";
      el.qrWebLink.value = "";
      el.downloadQrBtn.removeAttribute("href");
      return;
    }

    state.qr = data;

    const payloadObject = data.qrPayload || data.qr?.payload || {};
    const payloadString = typeof payloadObject === "string" ? payloadObject : JSON.stringify(payloadObject, null, 2);
    const qrRaw = data.qr?.value || payloadString;
    const qrImage = `https://api.qrserver.com/v1/create-qr-code/?size=420x420&data=${encodeURIComponent(qrRaw)}`;

    el.qrCard.className = "qr-card";
    const img = document.createElement("img");
    img.src = qrImage;
    img.alt = "Donation QR";
    el.qrCard.replaceChildren(img);
    el.qrPayloadValue.value = payloadString;
    el.qrDeepLink.value = data.deepLink || "";
    el.qrWebLink.value = data.webLink || "";
    el.downloadQrBtn.href = qrImage;
  }

  async function onGenerateQr(event) {
    event.preventDefault();
    setBusy(el.generateQrBtn, true, "Generating...", "Generate QR");

    try {
      const fundId = (el.qrFundSelect.value || "").trim();
      const amount = (el.qrAmountInput.value || "").trim();
      if (!fundId) throw new Error("Select a fund first");

      const data = await apiRequest("/api/churches/me/qr" + buildQuery({ fundId, amount }));
      renderQrCard(data);
      toast("QR generated.", "success");
    } catch (err) {
      toast(err.message || "QR generation failed.", "error");
    } finally {
      setBusy(el.generateQrBtn, false, "Generating...", "Generate QR");
    }
  }

  async function copyToClipboard(text, successMessage) {
    if (!text) {
      toast("Nothing to copy yet.", "error");
      return;
    }
    try {
      await navigator.clipboard.writeText(text);
      toast(successMessage || "Copied.", "success");
    } catch (_err) {
      toast("Copy failed. Please copy manually.", "error");
    }
  }

  async function shareQrLink() {
    const link = el.qrWebLink.value || el.qrDeepLink.value;
    if (!link) {
      toast("Generate QR first.", "error");
      return;
    }

    if (navigator.share) {
      try {
        await navigator.share({ title: "Churpay donation link", url: link });
        return;
      } catch (_err) {
        // Fallback to clipboard below.
      }
    }

    await copyToClipboard(link, "Link copied for sharing.");
  }

  function normalizeChurchLifeProfileForPeople(row = {}) {
    return {
      ...row,
      id: row?.id || row?.memberPk || row?.member_pk || "",
      memberPk: row?.memberPk || row?.member_pk || row?.id || "",
      memberId: row?.memberId || row?.member_id || "",
      fullName: row?.fullName || row?.personName || "",
      phone: row?.phone || row?.memberPhone || "",
      email: row?.email || row?.memberEmail || "",
      role: row?.role || "member",
      createdAt: row?.createdAt || row?.memberCreatedAt || row?.member_created_at || "",
      updatedAt: row?.updatedAt || row?.profileUpdatedAt || row?.updated_at || "",
    };
  }

  async function loadChurchLifePeopleFallback(query = {}) {
    const data = await safeWorkspaceRequest(
      () =>
        apiRequest(
          "/api/admin/church-life/member-profiles" +
            buildQuery({
              search: query.search || "",
              limit: query.limit || 50,
              offset: query.offset || 0,
            })
        ),
      { profiles: [], meta: { count: 0, returned: 0, limit: query.limit || 50, offset: query.offset || 0 } }
    );
    const profiles = Array.isArray(data?.profiles) ? data.profiles.map(normalizeChurchLifeProfileForPeople) : [];
    const role = String(query.role || "").trim().toLowerCase();
    const filtered = role ? profiles.filter((row) => String(row?.role || "").trim().toLowerCase() === role) : profiles;
    return {
      members: filtered,
      meta: {
        ...(data?.meta || {}),
        count: Number(data?.meta?.count || filtered.length),
        returned: filtered.length,
        limit: Number(data?.meta?.limit || query.limit || 50),
        offset: Number(data?.meta?.offset || query.offset || 0),
        source: "church-life",
      },
    };
  }

  async function loadMembers() {
    state.memberRecordCache = {};
    renderSkeletonRows(el.membersBody, 7, 6);

    const query = {
      search: state.memberFilters.search || "",
      role: state.memberFilters.role || "",
      limit: Math.max(1, Math.min(200, Number(state.memberFilters.limit || 50))),
      offset: Math.max(0, Number(state.memberMeta?.offset || 0)),
    };

    try {
      let data = await apiRequest("/api/admin/members" + buildQuery(query));
      let rows = applyMemberSort((data && data.members) || []);
      let meta = (data && data.meta) || { count: rows.length, returned: rows.length, limit: query.limit, offset: query.offset };
      if (!rows.length) {
        const fallbackData = await loadChurchLifePeopleFallback(query);
        const fallbackRows = applyMemberSort((fallbackData && fallbackData.members) || []);
        if (fallbackRows.length) {
          data = fallbackData;
          rows = fallbackRows;
          meta = fallbackData.meta || { count: fallbackRows.length, returned: fallbackRows.length, limit: query.limit, offset: query.offset };
        }
      }
      state.members = rows;
      state.memberMeta = meta;

      if (!rows.length) {
        state.selectedMemberId = "";
        state.pendingMemberRecordOpen = false;
        renderEmpty(el.membersBody, 7, "No members found for current filters.");
        closeMemberRecordDialog();
        renderSelectedMemberDetail(null);
      } else {
        const canEditRoles = isChurchAdminRole(state.profile?.role);
        renderRowsWithFragment(
          el.membersBody,
          rows.map((member) => {
            const tr = document.createElement("tr");
            const roleLower = String(member.role || "member").toLowerCase();
            const roleClass = roleLower === "admin" ? "paid" : roleLower === "accountant" ? "pending" : "pending";
            const memberId = String(member.memberId || member.member_id || "").trim();
            const memberKey = memberRowKey(member);
            tr.dataset.memberId = memberKey;
            tr.tabIndex = 0;
            tr.setAttribute("aria-selected", "false");
            const nameTd = document.createElement("td");
            const cell = document.createElement("div");
            cell.className = "member-row-cell";
            const strong = document.createElement("strong");
            strong.className = "member-row-name";
            strong.textContent = member.fullName || "-";
            cell.appendChild(strong);
            if (memberId) {
              const sub = document.createElement("div");
              sub.className = "member-row-subline";
              sub.textContent = `Member ID ${memberId}`;
              cell.appendChild(sub);
            }
            nameTd.appendChild(cell);
            tr.appendChild(nameTd);
            tr.appendChild(createTableCell(member.phone || "-"));
            tr.appendChild(createTableCell(member.email || "-"));
            const profileBits = joinWorkspaceBits([
              member.memberId || member.member_id ? `ID ${member.memberId || member.member_id}` : "",
              member.dateOfBirth || member.date_of_birth ? `DOB ${formatDateOnly(member.dateOfBirth || member.date_of_birth)}` : "",
              member.suburb || member.city ? [member.suburb, member.city].filter(Boolean).join(", ") : "",
              member.whatsappNumber ? `WhatsApp ${member.whatsappNumber}` : "",
              member.occupation || "",
              member.baptismStatus && String(member.baptismStatus).toUpperCase() !== "UNKNOWN"
                ? `Baptism ${labelizeToken(member.baptismStatus, "")}`
                : "",
            ]);
            tr.appendChild(createTableCell(profileBits || "-"));
            const roleTd = document.createElement("td");
            if (canEditRoles) {
              const select = document.createElement("select");
              select.className = "role-inline-select";
              select.dataset.memberId = String(member.id || "");
              select.dataset.memberName = String(member.fullName || member.email || member.phone || "member");
              select.dataset.currentRole = roleLower;
              select.disabled = member.id === state.profile?.id;
              ADMIN_MEMBER_ROLE_OPTIONS.forEach(([value, label]) => {
                const option = document.createElement("option");
                option.value = value;
                option.textContent = label;
                option.selected = roleLower === value;
                select.appendChild(option);
              });
              roleTd.appendChild(select);
            } else {
              roleTd.appendChild(createBadgeNode(roleClass, roleLower));
            }
            tr.appendChild(roleTd);
            tr.appendChild(createTableCell(formatDate(member.createdAt || member.created_at)));
            const actionTd = document.createElement("td");
            actionTd.className = "member-actions-cell";
            const detailsBtn = document.createElement("button");
            detailsBtn.type = "button";
            detailsBtn.className = "btn ghost member-manage-btn member-details-btn";
            detailsBtn.setAttribute("data-member-detail-action", "open");
            detailsBtn.textContent = "Details";
            actionTd.appendChild(detailsBtn);
            tr.appendChild(actionTd);
            return tr;
          })
        );

        if (canEditRoles) {
          $$(".role-inline-select").forEach((select) => {
            select.addEventListener(
              "change",
              async (event) => {
                const node = event.target;
                const memberId = node.getAttribute("data-member-id") || "";
                const memberName = node.getAttribute("data-member-name") || "member";
                const previousRole = node.getAttribute("data-current-role") || "";
                const nextRole = String(node.value || "").toLowerCase();
                if (!memberId || !nextRole) return;

                const confirmed = await confirmAction({
                  title: "Change member role",
                  body: `Set ${memberName} to ${nextRole.toUpperCase()}?`,
                  okLabel: "Change role",
                });
                if (!confirmed) {
                  node.value = previousRole || "member";
                  return;
                }

                node.disabled = true;
                try {
                  await apiRequest(`/api/admin/members/${encodeURIComponent(memberId)}/role`, {
                    method: "PATCH",
                    body: { role: nextRole },
                  });
                  node.setAttribute("data-current-role", nextRole);
                  toast(`Role updated for ${memberName}.`, "success");
                } catch (err) {
                  node.value = previousRole || "member";
                  toast(err.message || "Could not update role.", "error");
                } finally {
                  node.disabled = false;
                }
              },
              { passive: true }
            );
          });
        }

        const selectedRow = rows.find((member) => memberRowKey(member) === String(state.selectedMemberId || ""));
        if (!selectedRow) {
          closeMemberRecordDialog();
          state.selectedMemberId = memberRowKey(rows[0]);
          state.pendingMemberRecordOpen = false;
        }
        updateMemberRowSelection();
        await syncSelectedMemberDetail();
        if (selectedRow && state.pendingMemberRecordOpen) {
          openMemberRecordDialog();
        }
        state.pendingMemberRecordOpen = false;
      }

      el.memberMeta.textContent = !rows.length
        ? "0 total"
        : `${formatCount(Number(meta.count || rows.length))} total`;
      syncMemberSortUi();
      updateMemberPager();
    } catch (err) {
      if (err.status === 404) {
        state.selectedMemberId = "";
        state.pendingMemberRecordOpen = false;
        renderEmpty(el.membersBody, 7, "Members endpoint is not enabled yet on this deploy.");
        el.memberMeta.textContent = "Unavailable";
        closeMemberRecordDialog();
        renderSelectedMemberDetail(null);
        syncMemberSortUi();
        updateMemberPager();
        return;
      }
      throw err;
    }
  }

  async function exportMembers() {
    const query = {
      search: state.memberFilters.search || "",
      role: state.memberFilters.role || "",
      limit: 5000,
      offset: 0,
    };
    let data = await apiRequest("/api/admin/members" + buildQuery(query));
    let rows = applyMemberSort((data && data.members) || []);
    if (!rows.length) {
      const fallbackData = await loadChurchLifePeopleFallback(query);
      const fallbackRows = applyMemberSort((fallbackData && fallbackData.members) || []);
      if (fallbackRows.length) {
        data = fallbackData;
        rows = fallbackRows;
      }
    }
    const header = ["Name", "Member ID", "Phone", "Email", "Role", "Date of birth", "Suburb", "City", "WhatsApp", "Occupation", "Joined"];
    const csv = [
      header.join(","),
      ...rows.map((member) =>
        [
          member?.fullName || "",
          member?.memberId || member?.member_id || "",
          member?.phone || "",
          member?.email || "",
          member?.role || "",
          member?.dateOfBirth || member?.date_of_birth || "",
          member?.suburb || "",
          member?.city || "",
          member?.whatsappNumber || "",
          member?.occupation || "",
          formatDate(member?.createdAt || member?.created_at),
        ]
          .map((value) => `"${String(value ?? "").replace(/"/g, '""')}"`)
          .join(",")
      ),
    ].join("\n");

    const blob = new Blob([csv], { type: "text/csv;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `members-${isoTodayLocal()}.csv`;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }

  function memberRowKey(member) {
    return String(member?.memberPk || member?.member_pk || member?.id || "").trim();
  }

  function memberProfileInitials(value) {
    const normalized = String(value || "")
      .trim()
      .split(/\s+/)
      .filter(Boolean)
      .slice(0, 2)
      .map((token) => token.charAt(0).toUpperCase())
      .join("");
    return normalized || "CP";
  }

  function renderMemberProfileAvatar(name, profilePhotoDataUrl, size = "large") {
    const label = String(name || "Member").trim() || "Member";
    const photo = String(profilePhotoDataUrl || "").trim();
    const sizeClass = size === "small" ? "people-member-avatar-small" : "people-member-avatar-large";
    if (photo) {
      return `
        <span class="people-member-avatar ${sizeClass}">
          <img src="${escapeHtml(photo)}" alt="${escapeHtml(label)}" loading="lazy" />
        </span>
      `;
    }
    return `
      <span class="people-member-avatar ${sizeClass} people-member-avatar-fallback" aria-hidden="true">
        ${escapeHtml(memberProfileInitials(label))}
      </span>
    `;
  }

  function createMemberProfileAvatarNode(name, profilePhotoDataUrl, size = "large") {
    const label = String(name || "Member").trim() || "Member";
    const photo = String(profilePhotoDataUrl || "").trim();
    const sizeClass = size === "small" ? "people-member-avatar-small" : "people-member-avatar-large";
    const avatar = document.createElement("span");
    avatar.className = `people-member-avatar ${sizeClass}`;
    if (photo) {
      const img = document.createElement("img");
      img.src = photo;
      img.alt = label;
      img.loading = "lazy";
      avatar.appendChild(img);
      return avatar;
    }
    avatar.classList.add("people-member-avatar-fallback");
    avatar.setAttribute("aria-hidden", "true");
    avatar.textContent = memberProfileInitials(label);
    return avatar;
  }

  function createMetaLineNode(text) {
    const node = document.createElement("p");
    node.className = "meta-line";
    node.textContent = String(text || "").trim();
    return node;
  }

  function createMemberDetailFact(label, value) {
    const fact = document.createElement("div");
    fact.className = "people-member-inline-fact";
    const labelNode = document.createElement("span");
    labelNode.textContent = label;
    const valueNode = document.createElement("strong");
    valueNode.textContent = value;
    fact.append(labelNode, valueNode);
    return fact;
  }

  function createLabeledField(label, control, extraClass = "") {
    const wrapper = document.createElement("label");
    wrapper.className = extraClass ? `field ${extraClass}` : "field";
    const text = document.createElement("span");
    text.textContent = label;
    wrapper.append(text, control);
    return wrapper;
  }

  function createInputControl({ name, type = "text", value = "", placeholder = "", required = false }) {
    const input = document.createElement("input");
    input.name = name;
    input.type = type;
    input.value = String(value || "");
    if (placeholder) input.placeholder = placeholder;
    if (required) input.required = true;
    return input;
  }

  function createCheckboxField(label, name, checked) {
    const wrapper = document.createElement("label");
    wrapper.className = "field field-checkbox";
    const input = document.createElement("input");
    input.name = name;
    input.type = "checkbox";
    input.checked = checked === true;
    const text = document.createElement("span");
    text.textContent = label;
    wrapper.append(input, text);
    return wrapper;
  }

  function createTextareaField(label, name, value, rows = 5, placeholder = "") {
    const textarea = document.createElement("textarea");
    textarea.name = name;
    textarea.rows = rows;
    textarea.value = String(value || "");
    if (placeholder) textarea.placeholder = placeholder;
    return createLabeledField(label, textarea, "people-member-form-notes");
  }

  function createSelectField(label, name, value, options = []) {
    const select = document.createElement("select");
    select.name = name;
    options.forEach((option) => {
      const optionNode = document.createElement("option");
      optionNode.value = String(option?.value || "");
      optionNode.textContent = String(option?.label || option?.value || "");
      optionNode.selected = String(value || "") === String(optionNode.value);
      select.appendChild(optionNode);
    });
    return createLabeledField(label, select);
  }

  function createSummaryListNode(items = [], emptyMessage = "No additional details on this record yet.") {
    const rows = items.filter((item) => String(item?.value || "").trim());
    if (!rows.length) return createMetaLineNode(emptyMessage);
    const list = document.createElement("dl");
    list.className = "operations-followup-detail-facts";
    rows.forEach((item) => {
      const fact = document.createElement("div");
      fact.className = "operations-followup-detail-fact";
      const dt = document.createElement("dt");
      dt.textContent = String(item.label || "");
      const dd = document.createElement("dd");
      dd.textContent = String(item.value || "");
      fact.append(dt, dd);
      list.appendChild(fact);
    });
    return list;
  }

  function createPeopleMemberChildrenNode(children = []) {
    const activeChildren = children.filter((row) => row?.active !== false);
    if (!activeChildren.length) return createMetaLineNode("No household children linked to this member record yet.");
    const list = document.createElement("ul");
    list.className = "operations-followup-detail-list";
    activeChildren.slice(0, 8).forEach((row) => {
      const item = document.createElement("li");
      const strong = document.createElement("strong");
      strong.textContent = String(row.childName || row.childMemberName || "Child");
      item.appendChild(strong);
      const meta = joinWorkspaceBits([
        row.relationship ? labelizeToken(row.relationship, "") : "",
        row.schoolGrade || "",
        row.dateOfBirth ? formatDateOnly(row.dateOfBirth) : "",
      ]);
      if (meta) {
        const span = document.createElement("span");
        span.textContent = meta;
        item.appendChild(span);
      }
      list.appendChild(item);
    });
    return list;
  }

  function createOperationsFollowupRelationshipsNode(relationships = []) {
    const activeRelationships = relationships.filter((row) => row?.active !== false);
    if (!activeRelationships.length) return createMetaLineNode("No extra family relationships on record.");
    const list = document.createElement("ul");
    list.className = "operations-followup-detail-list";
    activeRelationships.slice(0, 5).forEach((row) => {
      const item = document.createElement("li");
      const related = row?.relatedMember || {};
      const strong = document.createElement("strong");
      strong.textContent = String(related.fullName || related.memberId || "Family member");
      item.appendChild(strong);
      const meta = joinWorkspaceBits([
        row.relationshipType ? labelizeToken(row.relationshipType, "") : "",
        related.phone || "",
        related.email || "",
      ]);
      if (meta) {
        const span = document.createElement("span");
        span.textContent = meta;
        item.appendChild(span);
      }
      list.appendChild(item);
    });
    return list;
  }

  function createOperationsFollowupActivityNode(record) {
    const attendanceRows = Array.isArray(record?.attendance) ? record.attendance : [];
    const latestAttendance = attendanceRows[0] || null;
    const latestAttendanceLabel = latestAttendance
      ? joinWorkspaceBits([
          latestAttendance.serviceName || "",
          latestAttendance.serviceDate ? formatDateOnly(latestAttendance.serviceDate) : "",
          latestAttendance.checkedInAt ? "Checked in" : latestAttendance.apologyStatus ? labelizeToken(latestAttendance.apologyStatus, "") : "",
        ])
      : "";
    const openFollowups = Array.isArray(record?.followups)
      ? record.followups.filter((row) => !isDoneLikeStatus(row?.status)).length
      : null;
    const givingSummary = record?.giving?.summary || {};
    return createSummaryListNode([
      { label: "Latest attendance", value: latestAttendanceLabel || "No attendance context yet" },
      { label: "Open follow-ups", value: openFollowups != null ? formatCount(openFollowups) : "" },
      { label: "Giving total", value: Number.isFinite(Number(givingSummary?.totalAmount)) ? formatMoney(givingSummary.totalAmount) : "" },
      { label: "Last gift", value: givingSummary?.lastGiftAt ? formatDate(givingSummary.lastGiftAt) : "" },
    ]);
  }

  function createOperationsFollowupDetailSection(title, content, extraClass = "") {
    const section = document.createElement("section");
    section.className = extraClass
      ? `operations-followup-detail-section ${extraClass}`
      : "operations-followup-detail-section";
    const heading = document.createElement("h3");
    heading.textContent = title;
    section.appendChild(heading);
    if (Array.isArray(content)) {
      content.forEach((node) => node && section.appendChild(node));
    } else if (content) {
      section.appendChild(content);
    }
    return section;
  }

  function createEmptyStateNode(message) {
    const node = document.createElement("div");
    node.className = "empty-state";
    node.textContent = String(message || "");
    return node;
  }

  function createBadgeNode(className, label) {
    const badge = document.createElement("span");
    badge.className = `badge ${className}`;
    badge.textContent = String(label || "");
    return badge;
  }

  function createHomeGrowthUpgradeNode(detail) {
    const card = document.createElement("div");
    card.className = "home-focus-card";
    const copy = document.createElement("div");
    copy.className = "home-focus-copy";
    const chip = document.createElement("span");
    chip.className = "home-focus-chip";
    chip.textContent = "Growth insights";
    const text = document.createElement("div");
    text.className = "home-focus-text";
    const heading = document.createElement("h2");
    heading.textContent = "Unlock ChurPay Growth insights";
    const para = document.createElement("p");
    para.textContent = detail || "Activate Growth to bring church health and trend insights into Home.";
    text.append(heading, para);
    copy.append(chip, text);
    const button = document.createElement("button");
    button.className = "btn primary";
    button.type = "button";
    button.dataset.jumpTab = "settings";
    button.textContent = "Open Growth setup";
    card.append(copy, button);
    return card;
  }

  function fillSelectWithSingleOption(select, label, disabled = true) {
    if (!select) return;
    const option = document.createElement("option");
    option.value = "";
    option.textContent = String(label || "");
    select.replaceChildren(option);
    select.disabled = !!disabled;
  }

  function fillSelectWithOptions(select, rows, valueGetter, labelGetter, selectedValue = "") {
    if (!select) return;
    const fragment = document.createDocumentFragment();
    (Array.isArray(rows) ? rows : []).forEach((row) => {
      const option = document.createElement("option");
      option.value = String(valueGetter(row) || "");
      option.textContent = String(labelGetter(row) || "");
      fragment.appendChild(option);
    });
    select.replaceChildren(fragment);
    select.value = String(selectedValue || "");
    select.disabled = false;
  }

  function currentMemberRow() {
    return state.members.find((member) => memberRowKey(member) === String(state.selectedMemberId || "")) || null;
  }

  function updateMemberRowSelection() {
    if (!el.membersBody) return;
    Array.from(el.membersBody.querySelectorAll("tr[data-member-id]")).forEach((rowEl) => {
      const active = String(rowEl.getAttribute("data-member-id") || "") === String(state.selectedMemberId || "");
      rowEl.classList.toggle("is-selected", active);
      rowEl.setAttribute("aria-selected", active ? "true" : "false");
    });
  }

  function formatPeopleMemberTags(tags = []) {
    const normalized = Array.isArray(tags) ? tags.map((tag) => String(tag || "").trim()).filter(Boolean) : [];
    if (!normalized.length) return `<p class="meta-line">No tags on this member record yet.</p>`;
    return `
      <div class="people-member-tag-list">
        ${normalized.slice(0, 10).map((tag) => `<span class="people-member-tag">${escapeHtml(tag)}</span>`).join("")}
      </div>
    `;
  }

  function renderSelectedMemberDetail(row, detailState = {}) {
    if (!el.memberDetailBody) return;

    if (!row) {
      if (el.memberDetailTitle) el.memberDetailTitle.textContent = "Member record";
      if (el.memberDetailMeta) {
        el.memberDetailMeta.textContent = "Open the full registered member record from the list below.";
      }
      el.memberDetailBody.classList.add("empty-state");
      el.memberDetailBody.textContent =
        "Select a member row to open contact details, address, household, children, and church activity in a full member record form.";
      return;
    }

    const detailTitle = row.fullName || row.memberId || row.email || row.phone || "Member";
    const metaLine = joinWorkspaceBits([
      row.memberId ? `Member ID ${row.memberId}` : "",
      row.role ? labelizeToken(row.role, "") : "",
      row.createdAt || row.created_at ? `Joined ${formatDate(row.createdAt || row.created_at)}` : "",
    ]);
    if (el.memberDetailTitle) el.memberDetailTitle.textContent = detailTitle;
    if (el.memberDetailMeta) {
      el.memberDetailMeta.textContent = metaLine || "Registered member details and activity context.";
    }

    if (detailState?.loading) {
      el.memberDetailBody.classList.remove("empty-state");
      el.memberDetailBody.replaceChildren(createMetaLineNode("Loading the full registered member record..."));
      return;
    }

    const basicContact = formatContactLine(row.phone, row.email);
    const basicDateOfBirth =
      typeof row.dateOfBirth === "string"
        ? row.dateOfBirth
        : (typeof row.date_of_birth === "string" ? row.date_of_birth : "");

    if (detailState?.unavailable || !detailState?.record) {
      el.memberDetailBody.classList.remove("empty-state");
      const grid = document.createElement("div");
      grid.className = "people-member-detail-grid";
      const memberSection = document.createElement("section");
      memberSection.className = "people-member-detail-section";
      const memberHeading = document.createElement("h3");
      memberHeading.textContent = "Member";
      memberSection.append(memberHeading, createSummaryListNode([
        { label: "Member ID", value: row.memberId || "" },
        { label: "Role", value: row.role ? labelizeToken(row.role, "") : "" },
        { label: "Date of birth", value: basicDateOfBirth ? formatDateOnly(basicDateOfBirth) : "" },
        { label: "Joined", value: row.createdAt || row.created_at ? formatDate(row.createdAt || row.created_at) : "" },
      ]));
      const contactSection = document.createElement("section");
      contactSection.className = "people-member-detail-section";
      const contactHeading = document.createElement("h3");
      contactHeading.textContent = "Contact";
      contactSection.append(contactHeading, createSummaryListNode([
        { label: "Primary contact", value: basicContact || "No contact details on this record" },
        { label: "Member detail", value: memberDetailUnavailableMessage(detailState?.error, "Full registered detail is unavailable right now.") },
      ]));
      grid.append(memberSection, contactSection);
      el.memberDetailBody.replaceChildren(grid);
      return;
    }

    const record = detailState.record || {};
    const member = record.member || {};
    const profile = record.profile || {};
    const family = record.family || {};
    const children = Array.isArray(family.children) ? family.children : [];
    const relationships = Array.isArray(family.relationships) ? family.relationships : [];
    const contactLine = formatContactLine(member.phone, member.email) || basicContact;
    const alternateContact = formatContactLine(profile.whatsappNumber, profile.alternatePhone);
    const emergencyContact = joinWorkspaceBits([
      profile.emergencyContactName || "",
      profile.emergencyContactRelation || "",
      profile.emergencyContactPhone || "",
    ]);
    const householdLine = joinWorkspaceBits([
      profile.householdName || "",
      profile.householdRole ? labelizeToken(profile.householdRole, "") : "",
    ]);
    const joinDate = member.joinDate || profile.joinDate || member.createdAt || row.createdAt || row.created_at || "";
    const ministryTags = Array.isArray(profile.ministryTags) ? profile.ministryTags : [];

    const dateOfBirthLabel = member.dateOfBirth
      ? formatDateOnly(member.dateOfBirth)
      : (basicDateOfBirth ? formatDateOnly(basicDateOfBirth) : "Not set");
    const roleLabel = member.role ? labelizeToken(member.role, "") : row.role ? labelizeToken(row.role, "") : "Member";
    const baptismStatus = String(profile.baptismStatus || "UNKNOWN").trim().toUpperCase() || "UNKNOWN";
    const notesValue = String(profile.notes || "").trim();
    const tagsValue = ministryTags.join(", ");

    el.memberDetailBody.classList.remove("empty-state");
    const form = document.createElement("form");
    form.className = "people-member-record-form";
    form.setAttribute("data-member-record-form", "true");

    const grid = document.createElement("div");
    grid.className = "people-member-form-grid";

    const identitySection = document.createElement("section");
    identitySection.className = "portal-form-section people-member-form-section people-member-form-section-wide";
    const identityHead = document.createElement("div");
    identityHead.className = "portal-form-section-head people-member-form-section-head";
    const identityHero = document.createElement("div");
    identityHero.className = "people-member-identity-hero";
    identityHero.append(
      createMemberProfileAvatarNode(member.fullName || row.fullName || "", profile.profilePhotoDataUrl, "large"),
      (() => {
        const wrapper = document.createElement("div");
        wrapper.append(createMetaLineNode("Member record"), (() => {
          const heading = document.createElement("h3");
          heading.textContent = "Identity and contact";
          return heading;
        })());
        return wrapper;
      })()
    );
    identityHead.append(
      identityHero,
      createMetaLineNode("Role and date of birth stay read-only here. They are shown for context.")
    );
    const readonlyStrip = document.createElement("div");
    readonlyStrip.className = "people-member-readonly-strip";
    readonlyStrip.append(
      createMemberDetailFact("Member ID", String(member.memberId || row.memberId || "-")),
      createMemberDetailFact("Role", String(roleLabel || "-")),
      createMemberDetailFact("Date of birth", String(dateOfBirthLabel))
    );
    const identityFields = document.createElement("div");
    identityFields.className = "filter-grid compact-grid people-member-form-fields";
    identityFields.append(
      createLabeledField("Full name", createInputControl({ name: "fullName", value: member.fullName || row.fullName || "", required: true })),
      createLabeledField("Phone", createInputControl({ name: "phone", value: member.phone || row.phone || "", placeholder: "0710000000" })),
      createLabeledField("Email", createInputControl({ name: "email", type: "email", value: member.email || row.email || "", placeholder: "member@church.org" })),
      createLabeledField("Join date", createInputControl({ name: "joinDate", type: "date", value: toDateInputValue(joinDate) }))
    );
    identitySection.append(identityHead, readonlyStrip, identityFields);

    const homeSection = document.createElement("section");
    homeSection.className = "portal-form-section people-member-form-section";
    const homeHead = document.createElement("div");
    homeHead.className = "portal-form-section-head people-member-form-section-head";
    homeHead.append((() => {
      const wrapper = document.createElement("div");
      wrapper.append(createMetaLineNode("Household"), (() => {
        const heading = document.createElement("h3");
        heading.textContent = "Home details";
        return heading;
      })());
      return wrapper;
    })());
    const homeFields = document.createElement("div");
    homeFields.className = "filter-grid compact-grid people-member-form-fields";
    homeFields.append(
      createLabeledField("Household name", createInputControl({ name: "householdName", value: profile.householdName || "" })),
      createLabeledField("Household role", createInputControl({ name: "householdRole", value: profile.householdRole || "", placeholder: "HEAD" })),
      createLabeledField("Address line 1", createInputControl({ name: "addressLine1", value: profile.addressLine1 || "" })),
      createLabeledField("Address line 2", createInputControl({ name: "addressLine2", value: profile.addressLine2 || "" })),
      createLabeledField("Suburb", createInputControl({ name: "suburb", value: profile.suburb || "" })),
      createLabeledField("City", createInputControl({ name: "city", value: profile.city || "" })),
      createLabeledField("Province", createInputControl({ name: "province", value: profile.province || "" })),
      createLabeledField("Postal code", createInputControl({ name: "postalCode", value: profile.postalCode || "" })),
      createLabeledField("Country", createInputControl({ name: "country", value: profile.country || "" }))
    );
    homeSection.append(homeHead, homeFields);

    const contactSection = document.createElement("section");
    contactSection.className = "portal-form-section people-member-form-section";
    const contactHead = document.createElement("div");
    contactHead.className = "portal-form-section-head people-member-form-section-head";
    contactHead.append((() => {
      const wrapper = document.createElement("div");
      wrapper.append(createMetaLineNode("Contacts"), (() => {
        const heading = document.createElement("h3");
        heading.textContent = "Additional details";
        return heading;
      })());
      return wrapper;
    })());
    const contactFields = document.createElement("div");
    contactFields.className = "filter-grid compact-grid people-member-form-fields";
    contactFields.append(
      createLabeledField("WhatsApp number", createInputControl({ name: "whatsappNumber", value: profile.whatsappNumber || "" })),
      createLabeledField("Alternate phone", createInputControl({ name: "alternatePhone", value: profile.alternatePhone || "" })),
      createLabeledField("Occupation", createInputControl({ name: "occupation", value: profile.occupation || "" })),
      createLabeledField("Emergency contact name", createInputControl({ name: "emergencyContactName", value: profile.emergencyContactName || "" })),
      createLabeledField("Emergency contact phone", createInputControl({ name: "emergencyContactPhone", value: profile.emergencyContactPhone || "" })),
      createLabeledField("Emergency contact relation", createInputControl({ name: "emergencyContactRelation", value: profile.emergencyContactRelation || "" }))
    );
    contactSection.append(contactHead, contactFields);

    const membershipSection = document.createElement("section");
    membershipSection.className = "portal-form-section people-member-form-section";
    const membershipHead = document.createElement("div");
    membershipHead.className = "portal-form-section-head people-member-form-section-head";
    membershipHead.append((() => {
      const wrapper = document.createElement("div");
      wrapper.append(createMetaLineNode("Church profile"), (() => {
        const heading = document.createElement("h3");
        heading.textContent = "Membership details";
        return heading;
      })());
      return wrapper;
    })());
    const membershipFields = document.createElement("div");
    membershipFields.className = "filter-grid compact-grid people-member-form-fields";
    membershipFields.append(
      createSelectField("Baptism status", "baptismStatus", baptismStatus, [
        { value: "UNKNOWN", label: "Unknown" },
        { value: "YES", label: "Yes" },
        { value: "NO", label: "No" },
      ]),
      createLabeledField("Ministry tags", createInputControl({ name: "ministryTags", value: tagsValue, placeholder: "ushers, choir, youth" })),
      createCheckboxField("Data consent", "consentData", profile.consentData),
      createCheckboxField("Contact consent", "consentContact", profile.consentContact),
      createTextareaField("Notes", "notes", notesValue, 5, "Member notes, pastoral context, or registration detail")
    );
    membershipSection.append(membershipHead, membershipFields);

    const familySection = document.createElement("section");
    familySection.className = "portal-form-section people-member-detail-section people-member-detail-section-wide";
    const familyHead = document.createElement("div");
    familyHead.className = "portal-form-section-head people-member-form-section-head";
    familyHead.append(
      (() => {
        const wrapper = document.createElement("div");
        wrapper.append(createMetaLineNode("Household and family"), (() => {
          const heading = document.createElement("h3");
          heading.textContent = "Household children";
          return heading;
        })());
        return wrapper;
      })(),
      (() => {
        const button = document.createElement("button");
        button.type = "button";
        button.className = "btn ghost people-member-section-action";
        button.setAttribute("data-member-children-action", "open");
        button.textContent = "Open Children's Church";
        return button;
      })()
    );
    const familyIntro = createMetaLineNode("These are household child profiles linked to this member as parent or guardian.");
    const familyStack = document.createElement("div");
    familyStack.className = "people-member-detail-stack";
    const childrenWrap = document.createElement("div");
    childrenWrap.append(createPeopleMemberChildrenNode(children));
    const relationshipsWrap = document.createElement("div");
    relationshipsWrap.append(createMetaLineNode("Relationships"), createOperationsFollowupRelationshipsNode(relationships));
    familyStack.append(childrenWrap, relationshipsWrap);
    familySection.append(familyHead, familyIntro, familyStack);

    const activitySection = document.createElement("section");
    activitySection.className = "portal-form-section people-member-detail-section";
    const activityHeading = document.createElement("h3");
    activityHeading.textContent = "Recent activity";
    activitySection.append(activityHeading, createOperationsFollowupActivityNode(record));

    grid.append(identitySection, homeSection, contactSection, membershipSection, familySection, activitySection);

    const actions = document.createElement("div");
    actions.className = "people-member-form-actions";
    const resetBtn = document.createElement("button");
    resetBtn.type = "reset";
    resetBtn.className = "btn ghost";
    resetBtn.textContent = "Reset";
    const saveBtn = document.createElement("button");
    saveBtn.type = "submit";
    saveBtn.className = "btn primary";
    saveBtn.setAttribute("data-member-save-btn", "true");
    saveBtn.textContent = "Save member record";
    actions.append(resetBtn, saveBtn);

    form.append(grid, actions);
    el.memberDetailBody.replaceChildren(form);
  }

  async function submitSelectedMemberDetailForm(formEl) {
    const row = currentMemberRow();
    if (!row) {
      toast("Select a member first.", "info");
      return;
    }
    const memberPk = memberRowKey(row);
    if (!memberPk) {
      toast("This member record cannot be edited from the current list.", "error");
      return;
    }

    const formData = new FormData(formEl);
    const textValue = (name) => String(formData.get(name) || "").trim();
    const nullableTextValue = (name) => {
      const value = textValue(name);
      return value || null;
    };
    const ministryTags = textValue("ministryTags")
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean);
    const saveBtn = formEl.querySelector("[data-member-save-btn='true']");
    const payload = {
      fullName: textValue("fullName"),
      phone: nullableTextValue("phone"),
      email: nullableTextValue("email"),
      joinDate: nullableTextValue("joinDate"),
      householdName: nullableTextValue("householdName"),
      householdRole: nullableTextValue("householdRole"),
      addressLine1: nullableTextValue("addressLine1"),
      addressLine2: nullableTextValue("addressLine2"),
      suburb: nullableTextValue("suburb"),
      city: nullableTextValue("city"),
      province: nullableTextValue("province"),
      postalCode: nullableTextValue("postalCode"),
      country: nullableTextValue("country"),
      whatsappNumber: nullableTextValue("whatsappNumber"),
      alternatePhone: nullableTextValue("alternatePhone"),
      occupation: nullableTextValue("occupation"),
      emergencyContactName: nullableTextValue("emergencyContactName"),
      emergencyContactPhone: nullableTextValue("emergencyContactPhone"),
      emergencyContactRelation: nullableTextValue("emergencyContactRelation"),
      baptismStatus: textValue("baptismStatus") || "UNKNOWN",
      ministryTags,
      consentData: formEl.elements.namedItem("consentData")?.checked === true,
      consentContact: formEl.elements.namedItem("consentContact")?.checked === true,
      notes: nullableTextValue("notes"),
    };

    try {
      setBusy(saveBtn, true, "Saving...", "Save member record");
      await apiRequest(`/api/admin/church-life/member-profiles/${encodeURIComponent(memberPk)}`, {
        method: "PUT",
        body: payload,
      });
      state.selectedMemberId = memberPk;
      await loadMembers();
      toast("Member record updated.", "success");
    } catch (err) {
      toast(err?.message || "Could not update member record.", "error");
    } finally {
      setBusy(saveBtn, false, "Saving...", "Save member record");
    }
  }

  function openSelectedMemberChildrenWorkspace() {
    if (!isTabAllowed("operations")) {
      toast("Church Life is not available in this role.", "info");
      return;
    }
    closeMemberRecordDialog();
    switchTab("operations", true);
    setOperationsView("children");
  }

  async function syncSelectedMemberDetail() {
    const row = currentMemberRow();
    if (!row) {
      renderSelectedMemberDetail(null);
      return;
    }

    const cacheKey = memberRowKey(row);
    const cached = state.memberRecordCache[cacheKey];
    if (cached && !cached.loading) {
      renderSelectedMemberDetail(row, cached);
      return;
    }

    renderSelectedMemberDetail(row, { loading: true });
    if (cached?.loading) return;
    state.memberRecordCache[cacheKey] = { loading: true };

    const detailState = await loadMemberRecordDetail(row);
    state.memberRecordCache[cacheKey] = detailState;

    const currentRow = currentMemberRow();
    if (currentRow && memberRowKey(currentRow) === cacheKey) {
      renderSelectedMemberDetail(currentRow, detailState);
    }
  }

  function workspaceBadgeClass(value) {
    const key = String(value || "").trim().toUpperCase();
    if (!key) return "pending";
    if (["ACTIVE", "CONFIRMED", "DONE", "SENT", "PAID", "COMPLETED", "SERVED", "LOW"].includes(key)) return "paid";
    if (["OPEN", "BOOKED", "TRIALING", "PENDING", "QUEUED", "DRAFT", "IN_PROGRESS", "ASSIGNED", "NEW", "MEDIUM", "HIGH"].includes(key)) {
      return "pending";
    }
    return "failed";
  }

  function growthPlanLabel(planCode) {
    return normalizeGrowthPlanCode(planCode) === "GROWTH_ANNUAL" ? "Growth Annual" : "Growth Monthly";
  }

  function growthPlanHint(planCode) {
    return normalizeGrowthPlanCode(planCode) === "GROWTH_ANNUAL"
      ? "Annual billing selected: R 4,990 per year."
      : "Monthly billing selected: R 499 per month.";
  }

  function normalizeGrowthPlanCode(value) {
    const key = String(value || "").trim().toUpperCase();
    if (key === "GROWTH_ANNUAL" || key === "CHURPAY_GROWTH_ANNUAL_4990") return "GROWTH_ANNUAL";
    return "GROWTH_MONTHLY";
  }

  function inferGrowthNextAction(status) {
    const key = String(status || "").trim().toUpperCase();
    if (key === "ACTIVE") return "NONE";
    if (key === "PAST_DUE" || key === "GRACE") return "UPDATE_PAYMENT";
    if (key === "SUSPENDED" || key === "CANCELED") return "RENEW";
    return "ACTIVATE";
  }

  function normalizeGrowthSubscription(raw) {
    const payload = raw && raw.subscription ? raw : { subscription: raw || null };
    const subscription = payload?.subscription && typeof payload.subscription === "object" ? payload.subscription : {};
    const status = String(payload?.status || subscription?.status || "SUSPENDED").trim().toUpperCase();
    const planCode = normalizeGrowthPlanCode(payload?.planCode || subscription?.planCode || subscription?.plan);
    return {
      hasAccess: typeof payload?.hasAccess === "boolean" ? payload.hasAccess : !!subscription?.hasAccess,
      nextAction: String(payload?.nextAction || inferGrowthNextAction(status)).trim().toUpperCase(),
      trialDaysRemaining:
        payload?.trialDaysRemaining == null ? null : Math.max(0, Number(payload.trialDaysRemaining || 0)),
      graceDaysRemaining:
        payload?.graceDaysRemaining == null ? null : Math.max(0, Number(payload.graceDaysRemaining || 0)),
      checkoutUrl: String(payload?.checkoutUrl || "").trim(),
      checkoutWarning: String(payload?.checkoutWarning || "").trim(),
      unavailable: !!payload?.unavailable,
      error: String(payload?.error || "").trim(),
      planCode,
      status,
      currentPeriodEnd: subscription?.currentPeriodEnd || subscription?.current_period_end || null,
      trialEndsAt: subscription?.trialEndsAt || subscription?.trial_ends_at || null,
      graceEndsAt: subscription?.graceEndsAt || subscription?.grace_ends_at || null,
      accessLevel: subscription?.accessLevel || subscription?.access_level || "",
      banner: subscription?.banner || "",
      note: subscription?.note || "",
    };
  }

  function growthStatusLabel(subscription) {
    const status = String(subscription?.status || "SUSPENDED").trim().toUpperCase();
    if (status === "ACTIVE") return "Active";
    if (status === "TRIALING") return "Trial";
    if (status === "PAST_DUE") return "Past due";
    if (status === "GRACE") return "Grace";
    if (status === "CANCELED") return "Canceled";
    return "Locked";
  }

  function growthStatusBadgeClass(subscription) {
    const status = String(subscription?.status || "SUSPENDED").trim().toUpperCase();
    if (status === "ACTIVE" || status === "TRIALING") return "active";
    if (status === "PAST_DUE" || status === "GRACE") return "pending";
    return "inactive";
  }

  function syncGrowthPlanHint() {
    if (!el.growthPlanHint) return;
    const planCode = normalizeGrowthPlanCode(el.growthPlanSelect?.value || state.growthSubscription?.planCode);
    el.growthPlanHint.textContent = growthPlanHint(planCode);
  }

  function renderGrowthSubscription(raw) {
    const normalized = normalizeGrowthSubscription(raw);
    state.growthSubscription = normalized;
    showGrowthSubscriptionCard(true);

    if (el.growthPlanSelect) {
      el.growthPlanSelect.value = normalized.planCode;
      el.growthPlanSelect.disabled = !isChurchAdminRole(state.profile?.role);
    }
    syncGrowthPlanHint();

    if (el.growthSubscriptionStatusBadge) {
      el.growthSubscriptionStatusBadge.className = `badge ${growthStatusBadgeClass(normalized)}`;
      el.growthSubscriptionStatusBadge.textContent = growthStatusLabel(normalized);
    }

    if (el.growthSubscriptionMeta) {
      const parts = [`Plan: ${growthPlanLabel(normalized.planCode)}.`];
      if (normalized.unavailable) {
        parts.push(normalized.error || "Growth subscription status is unavailable right now.");
      } else if (normalized.status === "ACTIVE" && normalized.currentPeriodEnd) {
        parts.push(`Active through ${formatDateOnly(normalized.currentPeriodEnd)}.`);
      } else if (normalized.status === "TRIALING") {
        parts.push(
          normalized.trialDaysRemaining != null
            ? `${formatCount(normalized.trialDaysRemaining)} day${Number(normalized.trialDaysRemaining) === 1 ? "" : "s"} left in trial.`
            : "Trial is active."
        );
      } else if ((normalized.status === "PAST_DUE" || normalized.status === "GRACE") && normalized.graceDaysRemaining != null) {
        parts.push(
          `${formatCount(normalized.graceDaysRemaining)} day${Number(normalized.graceDaysRemaining) === 1 ? "" : "s"} left before lock.`
        );
      } else if (!normalized.hasAccess) {
        parts.push("Church Life tools stay locked until activation is complete.");
      }
      if (normalized.checkoutWarning) parts.push(normalized.checkoutWarning);
      el.growthSubscriptionMeta.textContent = parts.join(" ");
    }

    if (el.requestGrowthActivationBtn) {
      const nextAction = normalized.nextAction || inferGrowthNextAction(normalized.status);
      let label = "Activate ChurPay Growth";
      if (nextAction === "PAYSTACK_CHECKOUT" || nextAction === "PAYFAST_CHECKOUT") label = "Continue activation";
      if (nextAction === "UPDATE_PAYMENT") label = "Update Growth payment";
      if (nextAction === "RENEW") label = "Renew ChurPay Growth";
      if (nextAction === "NONE") label = "Growth is active";
      el.requestGrowthActivationBtn.textContent = label;
      el.requestGrowthActivationBtn.disabled = !isChurchAdminRole(state.profile?.role) || nextAction === "NONE";
    }

    if (el.cancelGrowthSubscriptionBtn) {
      const canCancel = isChurchAdminRole(state.profile?.role) && ["ACTIVE", "TRIALING", "PAST_DUE", "GRACE"].includes(normalized.status);
      el.cancelGrowthSubscriptionBtn.classList.toggle("hidden", !canCancel);
      el.cancelGrowthSubscriptionBtn.textContent = normalized.status === "TRIALING" ? "Cancel trial" : "Cancel renewal";
      el.cancelGrowthSubscriptionBtn.disabled = !canCancel;
    }
  }

  async function loadGrowthSubscription() {
    showGrowthSubscriptionCard(true);
    try {
      const data = await safeWorkspaceRequest(() => apiRequest("/api/admin/church-operations/subscription"), {
        subscription: state.portalSettings?.churchOperations || state.growthSubscription || null,
      });
      renderGrowthSubscription(data);
    } catch (err) {
      const message = String(err?.message || "");
      if (message.toLowerCase().includes("join a church")) {
        showGrowthSubscriptionCard(false);
        return;
      }
      throw err;
    }
  }

  async function requestGrowthActivation() {
    if (!isChurchAdminRole(state.profile?.role)) {
      toast("Only church admins can activate ChurPay Growth.", "error");
      return;
    }

    const button = el.requestGrowthActivationBtn;
    const previousLabel = button?.textContent || "Activate ChurPay Growth";
    if (button) {
      button.disabled = true;
      button.textContent = "Working...";
    }

    try {
      const data = await apiRequest("/api/admin/church-operations/subscription/request", {
        method: "POST",
        body: { planCode: normalizeGrowthPlanCode(el.growthPlanSelect?.value || state.growthSubscription?.planCode) },
      });
      renderGrowthSubscription(data);

      if (data?.checkoutUrl) {
        const popup = window.open(data.checkoutUrl, "_blank", "noopener,noreferrer");
        if (!popup) window.location.assign(data.checkoutUrl);
        toast("Growth checkout opened. Finish payment to unlock Church Life.", "success", 5200);
        return;
      }

      if (data?.alreadyActive) {
        toast("ChurPay Growth is already active.", "info");
      } else if (data?.trialStarted) {
        toast("ChurPay Growth trial started.", "success");
      } else if (data?.checkoutWarning) {
        toast(data.checkoutWarning, "info", 5200);
      } else {
        toast("Growth activation request saved.", "success");
      }
    } catch (err) {
      toast(err?.message || "Could not activate ChurPay Growth.", "error");
    } finally {
      if (button) {
        button.disabled = false;
        button.textContent = previousLabel;
      }
      if (state.growthSubscription) renderGrowthSubscription(state.growthSubscription);
    }
  }

  async function cancelGrowthSubscription() {
    if (!isChurchAdminRole(state.profile?.role)) {
      toast("Only church admins can cancel ChurPay Growth.", "error");
      return;
    }
    const current = state.growthSubscription || {};
    const confirmed = await confirmAction({
      title: current.status === "TRIALING" ? "Cancel Growth trial" : "Cancel Growth renewal",
      body:
        current.status === "TRIALING"
          ? "Cancel this Growth trial? Church Life tools will lock when cancellation is applied."
          : "Cancel future Growth renewals? If the church has a paid period, access stays active until the period ends.",
      okLabel: current.status === "TRIALING" ? "Cancel trial" : "Cancel renewal",
      okVariant: "danger",
    });
    if (!confirmed) return;

    const button = el.cancelGrowthSubscriptionBtn;
    const previousLabel = button?.textContent || "Cancel renewal";
    try {
      if (button) {
        button.disabled = true;
        button.textContent = "Cancelling...";
      }
      const data = await apiRequest("/api/admin/church-operations/subscription/cancel", {
        method: "POST",
        body: {},
      });
      renderGrowthSubscription(data);
      toast("Growth renewal cancelled.", "success");
    } catch (err) {
      toast(err?.message || "Could not cancel Growth renewal.", "error", 5200);
    } finally {
      if (button) {
        button.disabled = false;
        button.textContent = previousLabel;
      }
      if (state.growthSubscription) renderGrowthSubscription(state.growthSubscription);
    }
  }

  function calculatePercentDelta(currentValue, previousValue) {
    const current = Number(currentValue || 0);
    const previous = Number(previousValue || 0);
    if (!Number.isFinite(current) || !Number.isFinite(previous) || previous === 0) return null;
    return ((current - previous) / Math.abs(previous)) * 100;
  }

  function riskBadgeClass(value) {
    const key = String(value || "").trim().toUpperCase();
    if (!key) return "pending";
    if (key === "LOW") return "paid";
    if (key === "MEDIUM") return "pending";
    return "failed";
  }

  function churchLifeServiceStatus(row) {
    if (row?.published === false) return { label: "Draft", tone: "DRAFT" };
    if (row?.checkInOpen) return { label: "Check-in open", tone: "ACTIVE" };
    if (row?.isClosed) return { label: "Closed", tone: "PENDING" };
    return { label: "Published", tone: "ACTIVE" };
  }

  function isDoneLikeStatus(value) {
    const key = String(value || "").trim().toUpperCase();
    return ["DONE", "CLOSED", "COMPLETED", "CANCELLED", "CANCELED"].includes(key);
  }

  const STAFF_FOLLOWUP_SUBJECT_ROLES = new Set(["admin", "accountant", "finance", "pastor", "volunteer", "usher", "teacher", "prayer_team_lead", "super"]);

  function isCareFollowupSubjectVisible(row) {
    const role = String(row?.memberRole || row?.role || "")
      .trim()
      .toLowerCase();
    return !role || role === "member" || !STAFF_FOLLOWUP_SUBJECT_ROLES.has(role);
  }

  function operationsMetricDisplay(value) {
    const numericValue = Number(value);
    if (!Number.isFinite(numericValue)) return "No data yet";
    return formatCount(numericValue);
  }

  function operationsDeltaLabel(currentValue, previousValue) {
    const current = Number(currentValue);
    if (!Number.isFinite(current)) return "No data yet";
    const previous = Number(previousValue);
    if (!Number.isFinite(previous)) return "No previous data";
    const delta = current - previous;
    if (delta === 0) return "No change vs last service";
    return `${delta > 0 ? "+" : "-"}${formatCount(Math.abs(delta))} vs last service`;
  }

  function operationsVisitorFollowupRows(followups = []) {
    return followups.filter((row) => {
      if (isDoneLikeStatus(row?.status)) return false;
      if (String(row?.followupType || "").trim().toUpperCase() === "VISITOR_CALL") return true;
      if (row?.isVisitorProfile) return true;
      return !!String(row?.visitorName || "").trim();
    });
  }

  function operationsAttendanceHistoryRows(attendanceData, overviewData) {
    const rawRows = Array.isArray(attendanceData?.rows) ? attendanceData.rows : [];
    const normalizedRows = rawRows
      .map((row) => {
        const attendance = Number(row?.totalAttendance);
        const children = Number(row?.childrenCount);
        const visitors = Number(row?.firstTimeGuests);
        return {
          key: String(row?.id || `${row?.serviceDate || ""}-${row?.serviceName || ""}`).trim(),
          serviceName: String(row?.serviceName || "Service").trim() || "Service",
          serviceDate: row?.serviceDate || null,
          totalAttendance: Number.isFinite(attendance) ? attendance : null,
          childrenCount: Number.isFinite(children) ? children : null,
          firstTimeGuests: Number.isFinite(visitors) ? visitors : null,
          updatedAt: row?.updatedAt || null,
          createdAt: row?.createdAt || null,
        };
      })
      .filter((row) => row.serviceDate || row.totalAttendance !== null)
      .sort((left, right) => {
        const dateCompare = String(right?.serviceDate || "").localeCompare(String(left?.serviceDate || ""));
        if (dateCompare !== 0) return dateCompare;
        return String(right?.updatedAt || right?.createdAt || "").localeCompare(String(left?.updatedAt || left?.createdAt || ""));
      });
    if (normalizedRows.length) return normalizedRows;

    const trendWeeks = Array.isArray(overviewData?.trend?.weeks) ? overviewData.trend.weeks : [];
    return trendWeeks
      .map((row) => {
        const attendance = Number(row?.attendance);
        return {
          key: String(row?.weekStart || "").trim(),
          serviceName: "Recorded service",
          serviceDate: row?.weekStart || null,
          totalAttendance: Number.isFinite(attendance) ? attendance : null,
          childrenCount: null,
          firstTimeGuests: null,
        };
      })
      .filter((row) => row.serviceDate || row.totalAttendance !== null)
      .reverse();
  }

  function operationsGrowthDirectionText(currentRow, previousRow, historyRows = []) {
    const current = Number(currentRow?.totalAttendance);
    const previous = Number(previousRow?.totalAttendance);
    if (Number.isFinite(current) && Number.isFinite(previous)) {
      const delta = current - previous;
      if (delta > 0) return `Attendance is up ${formatCount(delta)} vs the last service.`;
      if (delta < 0) return `Attendance is down ${formatCount(Math.abs(delta))} vs the last service.`;
      return "Attendance is holding steady vs the last service.";
    }
    if (Number.isFinite(current)) {
      return `Latest recorded attendance is ${formatCount(current)}.`;
    }
    return historyRows.length ? "Attendance history is still settling." : "No attendance history yet.";
  }

  function renderOperationsTrendChart(historyRows = [], chartEl = el.operationsTrendChart) {
    if (!chartEl) return;
    const svgNs = "http://www.w3.org/2000/svg";
    const chartRows = historyRows
      .filter((row) => Number.isFinite(Number(row?.totalAttendance)))
      .slice(0, 6)
      .reverse();

    if (!chartRows.length) {
      chartEl.className = "empty-state";
      chartEl.textContent = "No attendance history yet";
      return;
    }

    const width = 520;
    const height = 160;
    const padX = 18;
    const padTop = 18;
    const padBottom = 34;
    const values = chartRows.map((row) => Number(row?.totalAttendance || 0));
    const maxValue = Math.max(...values, 1);
    const xStep = chartRows.length === 1 ? 0 : (width - padX * 2) / (chartRows.length - 1);
    const plotHeight = height - padTop - padBottom;
    const darkTheme = currentTheme() === "dark";
    const axisColor = darkTheme ? "#314256" : "#d7e2eb";
    const pointFill = darkTheme ? "#132334" : "#ffffff";
    const labelColor = darkTheme ? "#9fb0c4" : "#667085";
    const points = chartRows.map((row, index) => {
      const value = Number(row?.totalAttendance || 0);
      const x = chartRows.length === 1 ? width / 2 : padX + index * xStep;
      const y = padTop + plotHeight - (value / maxValue) * plotHeight;
      return { row, value, x, y };
    });
    const pointList = points.map((point) => `${point.x},${point.y}`).join(" ");

    chartEl.className = "";
    const svg = document.createElementNS(svgNs, "svg");
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    svg.setAttribute("width", "100%");
    svg.setAttribute("height", "160");
    svg.setAttribute("role", "img");
    svg.setAttribute("aria-label", `Attendance trend for the last ${chartRows.length} services`);

    const axis = document.createElementNS(svgNs, "line");
    axis.setAttribute("x1", String(padX));
    axis.setAttribute("y1", String(height - padBottom));
    axis.setAttribute("x2", String(width - padX));
    axis.setAttribute("y2", String(height - padBottom));
    axis.setAttribute("stroke", axisColor);
    axis.setAttribute("stroke-width", "1");
    svg.appendChild(axis);

    const polyline = document.createElementNS(svgNs, "polyline");
    polyline.setAttribute("fill", "none");
    polyline.setAttribute("stroke", "#09A895");
    polyline.setAttribute("stroke-width", "3");
    polyline.setAttribute("stroke-linecap", "round");
    polyline.setAttribute("stroke-linejoin", "round");
    polyline.setAttribute("points", pointList);
    svg.appendChild(polyline);

    points.forEach((point) => {
      const circle = document.createElementNS(svgNs, "circle");
      circle.setAttribute("cx", String(point.x));
      circle.setAttribute("cy", String(point.y));
      circle.setAttribute("r", "4");
      circle.setAttribute("fill", pointFill);
      circle.setAttribute("stroke", "#09A895");
      circle.setAttribute("stroke-width", "2");
      svg.appendChild(circle);

      const text = document.createElementNS(svgNs, "text");
      text.setAttribute("x", String(point.x));
      text.setAttribute("y", String(height - 12));
      text.setAttribute("text-anchor", "middle");
      text.setAttribute("font-size", "10");
      text.setAttribute("fill", labelColor);
      text.textContent = formatDateShort(point.row?.serviceDate);
      svg.appendChild(text);
    });

    const meta = document.createElement("p");
    meta.className = "meta-line";
    meta.textContent = `Last ${formatCount(chartRows.length)} recorded service${chartRows.length === 1 ? "" : "s"}.`;
    chartEl.replaceChildren(svg, meta);
  }

  function renderOperationsOverview(overviewData, followupsData, attendanceData, servicesData = {}, groupsData = {}, prayerData = {}) {
    const attention = overviewData?.attention || {};
    const snapshot = overviewData?.snapshot || {};
    const followups = Array.isArray(followupsData?.followups)
      ? followupsData.followups.filter(isCareFollowupSubjectVisible)
      : [];
    const historyRows = operationsAttendanceHistoryRows(attendanceData, overviewData);
    const currentRow = historyRows[0] || null;
    const previousRow = historyRows[1] || null;
    const visitorFollowups = operationsVisitorFollowupRows(followups);
    const openCareRows = followups.filter((row) => !isDoneLikeStatus(row?.status));
    const activeGroups = Array.isArray(groupsData?.groups) ? groupsData.groups.filter((row) => row?.active !== false) : [];
    const openPrayerRows = Array.isArray(prayerData?.prayerRequests)
      ? prayerData.prayerRequests.filter((row) => String(row?.status || "").trim().toUpperCase() !== "CLOSED")
      : [];
    const primaryService = pickHomePrimaryService(servicesData);
    const primaryServiceStatus = primaryService ? churchLifeServiceStatus(primaryService) : null;
    const attendanceValue =
      currentRow?.totalAttendance != null
        ? currentRow.totalAttendance
        : !overviewData?.unavailable && Number(snapshot?.attendanceThisSunday || 0) > 0
          ? Number(snapshot.attendanceThisSunday || 0)
          : null;
    const childrenValue = currentRow?.childrenCount != null ? currentRow.childrenCount : null;
    const careCasesValue = followupsData?.unavailable ? null : openCareRows.length;
    const groupsValue = groupsData?.unavailable ? null : activeGroups.length;
    const prayerValue = prayerData?.unavailable ? null : openPrayerRows.length;

    if (el.operationsAttendance) el.operationsAttendance.textContent = operationsMetricDisplay(attendanceValue);
    if (el.operationsAttendanceDelta) {
      el.operationsAttendanceDelta.textContent = currentRow?.serviceDate
        ? formatDateOnly(currentRow.serviceDate)
        : operationsDeltaLabel(attendanceValue, previousRow?.totalAttendance);
    }
    if (el.operationsChildren) el.operationsChildren.textContent = operationsMetricDisplay(careCasesValue);
    if (el.operationsChildrenDelta) {
      el.operationsChildrenDelta.textContent = careCasesValue == null ? "No data yet" : `${formatCount(careCasesValue)} open`;
    }
    if (el.operationsVisitors) el.operationsVisitors.textContent = operationsMetricDisplay(groupsValue);
    if (el.operationsVisitorsDelta) {
      el.operationsVisitorsDelta.textContent = groupsValue == null ? "No data yet" : `${formatCount(groupsValue)} active`;
    }
    if (el.operationsVisitorFollowups) {
      el.operationsVisitorFollowups.textContent = operationsMetricDisplay(prayerValue);
    }
    if (el.operationsVisitorFollowupsMeta) {
      el.operationsVisitorFollowupsMeta.textContent = prayerData?.unavailable
        ? prayerData?.error || "Prayer state is unavailable right now."
        : prayerValue === 0
          ? "No active prayer requests right now"
          : `${formatCount(prayerValue)} active`;
    }

    if (el.operationsOverviewServiceTitle) {
      el.operationsOverviewServiceTitle.textContent = primaryService?.serviceName || "No service scheduled yet";
    }
    if (el.operationsOverviewServiceMeta) {
      const serviceMeta = [primaryService?.serviceDate ? formatDateOnly(primaryService.serviceDate) : "", primaryService?.location || ""]
        .filter(Boolean)
        .join(" • ");
      el.operationsOverviewServiceMeta.textContent = primaryService
        ? [serviceMeta, primaryServiceStatus?.label || ""].filter(Boolean).join(" • ")
        : servicesData?.unavailable
          ? servicesData?.error || "Service timing is unavailable right now."
          : "Create the next service, then move straight into the desk flows when the team is ready.";
    }
    if (el.operationsOverviewServiceBadge) {
      const badgeTone = workspaceBadgeClass(primaryServiceStatus?.tone || "PENDING");
      el.operationsOverviewServiceBadge.className = `badge ${badgeTone}`;
      el.operationsOverviewServiceBadge.textContent = primaryServiceStatus?.label || "No service";
    }
    if (el.operationsOverviewServiceNote) {
      let note = "Use Services & Check-ins for live church flow, then open Attendance once the service totals are ready.";
      if (primaryService?.checkInOpen) {
        note = "Live check-in management. Review attendance, manage children, and track volunteers.";
      } else if (primaryService?.published === false) {
        note = "This service is still in draft. Publish it from Services & Check-ins before the team starts working from it.";
      } else if (primaryService?.isClosed) {
        note = "This service is closed. Open Attendance to review totals or move to the next service in Services & Check-ins.";
      } else if (!primaryService && servicesData?.unavailable) {
        note = servicesData?.error || "Service readiness is unavailable right now.";
      }
      el.operationsOverviewServiceNote.textContent = note;
    }
    if (el.operationsOverviewPrimaryBtn) {
      const primaryAction = primaryService?.checkInOpen ? "door-desk" : primaryService ? "services" : "create-service";
      el.operationsOverviewPrimaryBtn.dataset.action = primaryAction;
      el.operationsOverviewPrimaryBtn.dataset.serviceId = String(primaryService?.id || "").trim();
      el.operationsOverviewPrimaryBtn.textContent = primaryService?.checkInOpen
        ? "Start check-in"
        : primaryService
          ? "Start check-in"
          : "Create service";
    }
    if (el.operationsOverviewSecondaryBtn) {
      el.operationsOverviewSecondaryBtn.dataset.action = "attendance";
      el.operationsOverviewSecondaryBtn.textContent = "Manage service";
    }
    if (el.operationsOverviewActionsMeta) {
      el.operationsOverviewActionsMeta.textContent = "Create and manage services, check-in desk, children workflow, and care from one calm workspace.";
    }
    if (el.operationsOverviewServicesBtn) {
      el.operationsOverviewServicesBtn.dataset.action = "services";
    }
    if (el.operationsOverviewKidsBtn) {
      el.operationsOverviewKidsBtn.dataset.action = "kids-desk";
      el.operationsOverviewKidsBtn.dataset.serviceId = String(primaryService?.id || "").trim();
    }
    if (el.operationsOverviewCareBtn) {
      el.operationsOverviewCareBtn.dataset.action = "care";
      el.operationsOverviewCareBtn.textContent = "Care";
    }
    if (el.operationsOverviewCommsBtn) {
      const commsEntry = visitorFollowups.length > 0 ? "visitors" : "followups";
      el.operationsOverviewCommsBtn.dataset.action = "comms";
      el.operationsOverviewCommsBtn.dataset.entry = commsEntry;
      el.operationsOverviewCommsBtn.textContent = visitorFollowups.length > 0 ? "Open visitor queue" : "Open Comms";
    }
    if (el.operationsOverviewRecentMeta) {
      el.operationsOverviewRecentMeta.textContent = historyRows.length
        ? `Last ${formatCount(Math.min(historyRows.length, 6))} recorded service${historyRows.length === 1 ? "" : "s"} are shown here.`
        : "Keep the latest service totals close, then open Attendance to correct or complete them.";
    }
    if (el.operationsOverviewQueueMeta) {
      el.operationsOverviewQueueMeta.textContent = followupsData?.unavailable
        ? "Unavailable"
        : openCareRows.length > 0
          ? `${formatCount(openCareRows.length)} open`
          : "0 open";
    }

    if (el.operationsMeta) {
      if (isCommunicationsTab()) {
        const openFollowups = followups.filter((row) => !isDoneLikeStatus(row.status));
        el.operationsMeta.textContent = `${formatCount(attention.firstTimeGuests || 0)} first-time guest(s), ${formatCount(
          openFollowups.length
        )} open follow-up item(s), and outbound comms tools in one workspace.`;
        return;
      }
      const parts = [];
      if (overviewData?.unavailable) {
        parts.push(overviewData?.error || "Church Life overview is unavailable right now.");
      } else {
        parts.push(primaryService?.serviceName ? `${primaryService.serviceName} is the next active service in Church Life.` : "Live ministry flow at a glance.");
        parts.push(`${formatCount(openCareRows.length)} open care case(s), ${formatCount(activeGroups.length)} active group(s), and ${formatCount(openPrayerRows.length)} prayer request(s).`);
      }
      if (followupsData?.unavailable) parts.push("Care queue is limited on this deploy.");
      el.operationsMeta.textContent = parts.join(" ");
    }

    renderOperationsTrendChart(historyRows);

    if (el.operationsTrendBody) {
      if (!historyRows.length) {
        renderEmpty(el.operationsTrendBody, 4, "No attendance history yet.");
      } else {
        renderRowsWithFragment(
          el.operationsTrendBody,
          historyRows.slice(0, 6).map((row) => {
            const tr = document.createElement("tr");
            const serviceMatch = Array.isArray(servicesData?.services)
              ? servicesData.services.find(
                  (service) =>
                    String(service?.serviceDate || "") === String(row?.serviceDate || "") &&
                    String(service?.serviceName || "").trim() === String(row?.serviceName || "").trim()
                )
              : null;
            const statusLabel = serviceMatch
              ? churchLifeServiceStatus(serviceMatch).label
              : String(row?.serviceDate || "") >= isoTodayLocal()
                ? "Active"
                : "Closed";
            tr.appendChild(createTableCell(row.serviceName || "Recorded service"));
            tr.appendChild(createTableCell(formatDateOnly(row.serviceDate)));
            tr.appendChild(createTableCell(operationsMetricDisplay(row.totalAttendance)));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(statusLabel), statusLabel));
            tr.appendChild(statusTd);
            return tr;
          })
        );
      }
    }

    if (el.operationsQueueBody) {
      if (!openCareRows.length) {
        renderEmpty(el.operationsQueueBody, 3, followupsData?.unavailable ? followupsData?.error || "Care queue is unavailable." : "No follow-ups due right now.");
      } else {
        renderRowsWithFragment(
          el.operationsQueueBody,
          openCareRows.slice(0, 8).map((row) => {
            const tr = document.createElement("tr");
            const personName = row.personName || row.visitorName || row.memberId || "Member";
            const title = row.title || formatFollowupTypeLabel(row.followupType) || "Care case";
            const showSubline = title && title !== personName;
            tr.dataset.overviewFollowupId = String(row?.id || "");
            tr.tabIndex = 0;
            tr.setAttribute("aria-label", `Open care case for ${personName}`);
            const nameTd = document.createElement("td");
            const cell = document.createElement("div");
            cell.className = "overview-care-cell";
            const strong = document.createElement("strong");
            strong.className = "overview-care-name";
            strong.textContent = personName;
            cell.appendChild(strong);
            if (showSubline) {
              const sub = document.createElement("div");
              sub.className = "overview-care-subline";
              sub.textContent = title;
              cell.appendChild(sub);
            }
            nameTd.appendChild(cell);
            tr.appendChild(nameTd);
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(row.status), String(row.status || "OPEN")));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(formatDateOnly(row.dueAt || row.createdAt)));
            return tr;
          })
        );
      }
    }
  }

  function operationsAttendanceStatDisplay(value, { hasData = true, decimals = 0 } = {}) {
    if (!hasData) return "No data yet";
    const numericValue = Number(value);
    if (!Number.isFinite(numericValue)) return "No data yet";
    if (decimals > 0) return numericValue.toFixed(decimals);
    return formatCount(numericValue);
  }

  function operationsAttendanceLatestLabel(summary, hasData) {
    if (!hasData) return "No data yet";
    const latestDate = summary?.latestServiceDate || null;
    const latestAttendance = Number(summary?.latestAttendance);
    if (!latestDate) return "No data yet";
    if (!Number.isFinite(latestAttendance)) return formatDateOnly(latestDate);
    return `${formatDateOnly(latestDate)} (${formatCount(latestAttendance)})`;
  }

  function renderOperationsAttendanceServiceOptions(services = []) {
    if (!el.operationsAttendanceServiceSelect) return;
    const currentValue = String(el.operationsAttendanceServiceSelect.value || "").trim();
    const rows = Array.isArray(services) ? services.filter((row) => !isConnectGroupServiceRow(row)) : [];
    const fragment = document.createDocumentFragment();
    const emptyOption = document.createElement("option");
    emptyOption.value = "";
    emptyOption.textContent = "No linked service";
    fragment.appendChild(emptyOption);
    rows.forEach((row) => {
      const option = document.createElement("option");
      option.value = String(row?.id || "").trim();
      const labelBits = [String(row?.serviceName || "Service").trim() || "Service"];
      if (row?.serviceDate) labelBits.push(formatDateOnly(row.serviceDate));
      if (row?.campusName) labelBits.push(row.campusName);
      option.textContent = labelBits.join(" | ");
      fragment.appendChild(option);
    });
    el.operationsAttendanceServiceSelect.replaceChildren(fragment);
    const todayIso = isoTodayLocal();
    const preferredRow =
      rows.find((row) => String(row?.id || "").trim() === currentValue) ||
      rows
        .filter((row) => row?.published !== false)
        .sort((left, right) => {
          const dateCompare = String(left?.serviceDate || "").localeCompare(String(right?.serviceDate || ""));
          if (dateCompare !== 0) return dateCompare;
          return String(left?.startsAt || "").localeCompare(String(right?.startsAt || ""));
        })
        .find((row) => String(row?.serviceDate || "") >= todayIso) ||
      rows.find((row) => row?.published !== false) ||
      rows[0] ||
      null;
    const nextValue = preferredRow ? String(preferredRow?.id || "").trim() : "";
    el.operationsAttendanceServiceSelect.value = nextValue;
  }

  function syncOperationsAttendanceFromService({ forceDate = false } = {}) {
    const serviceId = String(el.operationsAttendanceServiceSelect?.value || "").trim();
    const service = findOperationsServiceRow(serviceId);
    if (!service) {
      if (forceDate && el.operationsAttendanceDateInput && !el.operationsAttendanceDateInput.value) {
        el.operationsAttendanceDateInput.value = isoTodayLocal();
      }
      return;
    }
    if (el.operationsAttendanceDateInput && (forceDate || !String(el.operationsAttendanceDateInput.value || "").trim())) {
      el.operationsAttendanceDateInput.value = toDateInputValue(service.serviceDate) || isoTodayLocal();
    }
  }

  function syncOperationsAttendanceTotalFromBreakdown() {
    if (!el.operationsAttendanceTotalInput) return;
    const adults = Number(el.operationsAttendanceAdultsInput?.value || 0);
    const youth = Number(el.operationsAttendanceYouthInput?.value || 0);
    const children = Number(el.operationsAttendanceChildrenInput?.value || 0);
    const values = [adults, youth, children].filter((value) => Number.isFinite(value) && value >= 0);
    if (!values.length) {
      el.operationsAttendanceTotalInput.value = "";
      return;
    }
    el.operationsAttendanceTotalInput.value = String(values.reduce((sum, value) => sum + value, 0));
  }

  function resetOperationsAttendanceForm({ preserveService = true } = {}) {
    const preservedServiceId = preserveService ? String(el.operationsAttendanceServiceSelect?.value || "").trim() : "";
    if (el.operationsAttendanceForm) el.operationsAttendanceForm.reset();
    if (el.operationsAttendanceServiceSelect) {
      el.operationsAttendanceServiceSelect.value = preservedServiceId;
    }
    syncOperationsAttendanceFromService({ forceDate: true });
    syncOperationsAttendanceTotalFromBreakdown();
  }

  function renderOperationsAttendance(attendanceData, servicesData) {
    const services = Array.isArray(servicesData?.services) ? servicesData.services : [];
    const rows = Array.isArray(attendanceData?.rows)
      ? [...attendanceData.rows].sort((left, right) => {
          const dateCompare = String(right?.serviceDate || "").localeCompare(String(left?.serviceDate || ""));
          if (dateCompare !== 0) return dateCompare;
          return String(right?.updatedAt || right?.createdAt || "").localeCompare(
            String(left?.updatedAt || left?.createdAt || "")
          );
        })
      : [];
    const summary = attendanceData?.summary || {};
    const hasData = rows.length > 0 || Number(summary?.servicesTracked || 0) > 0;
    const latestRow = rows[0] || null;
    const previousRow = rows[1] || null;
    const latestFourRows = rows.slice(0, 4).filter((row) => Number.isFinite(Number(row?.totalAttendance)));
    const selectedServiceLabel = String(
      el.operationsAttendanceServiceSelect?.selectedOptions?.[0]?.textContent || ""
    ).trim();
    const latestTotal = latestRow
      ? Number(latestRow?.totalAttendance || 0)
      : Number(summary?.latestAttendance || 0);
    const previousTotal = previousRow ? Number(previousRow?.totalAttendance || 0) : null;
    const averageLastFour = latestFourRows.length
      ? latestFourRows.reduce((sum, row) => sum + Number(row?.totalAttendance || 0), 0) / latestFourRows.length
      : null;

    state.operationsAttendanceRows = rows;
    state.operationsAttendanceSummary = summary;
    if (services.length) {
      state.operationsServiceRows = [...services];
    }

    renderOperationsAttendanceServiceOptions(services);
    syncOperationsAttendanceFromService({ forceDate: !String(el.operationsAttendanceDateInput?.value || "").trim() });

    if (el.operationsAttendanceTracked) {
      el.operationsAttendanceTracked.textContent = operationsAttendanceStatDisplay(
        latestTotal,
        { hasData }
      );
    }
    if (el.operationsAttendanceAverage) {
      el.operationsAttendanceAverage.textContent = operationsAttendanceStatDisplay(averageLastFour, {
        hasData: latestFourRows.length > 0,
        decimals: 1,
      });
    }
    if (el.operationsAttendancePeak) {
      el.operationsAttendancePeak.textContent = operationsAttendanceStatDisplay(previousTotal, {
        hasData: previousRow !== null,
      });
    }
    if (el.operationsAttendanceLatest) {
      if (attendanceData?.unavailable) {
        el.operationsAttendanceLatest.textContent = attendanceData?.error || "Attendance tracking is unavailable right now.";
      } else if (latestRow) {
        const bits = [
          latestRow?.serviceName || "No linked service",
          formatDateOnly(latestRow?.serviceDate),
        ].filter(Boolean);
        el.operationsAttendanceLatest.textContent = bits.length ? bits.join(" · ") : "No data yet";
      } else {
        el.operationsAttendanceLatest.textContent = operationsAttendanceLatestLabel(summary, hasData);
      }
    }

    if (el.operationsAttendanceMeta) {
      if (attendanceData?.unavailable) {
        el.operationsAttendanceMeta.textContent = attendanceData?.error || "Attendance tracking is unavailable right now.";
      } else if (!hasData) {
        el.operationsAttendanceMeta.textContent = "Select a service to view attendance records and trends.";
      } else {
        el.operationsAttendanceMeta.textContent = `${selectedServiceLabel || "Latest services"} · ${formatCount(
          Number(summary?.servicesTracked || rows.length || 0)
        )} record(s) loaded.`;
      }
    }

    if (el.operationsAttendanceTrendMeta) {
      if (attendanceData?.unavailable) {
        el.operationsAttendanceTrendMeta.textContent = attendanceData?.error || "Attendance trend is unavailable right now.";
      } else if (rows.length) {
        el.operationsAttendanceTrendMeta.textContent = `${selectedServiceLabel || latestRow?.serviceName || "Attendance"} — last ${formatCount(
          Math.min(rows.length, 8)
        )} record(s).`;
      } else {
        el.operationsAttendanceTrendMeta.textContent = "Latest service movement stays visible here.";
      }
    }

    if (el.operationsAttendanceRecordsMeta) {
      if (attendanceData?.unavailable) {
        el.operationsAttendanceRecordsMeta.textContent = "Unavailable";
      } else if (latestRow) {
        el.operationsAttendanceRecordsMeta.textContent = `${formatCount(latestTotal)} latest total`;
      } else {
        el.operationsAttendanceRecordsMeta.textContent = `${formatCount(rows.length)} record${rows.length === 1 ? "" : "s"}`;
      }
    }

    renderOperationsTrendChart(rows, el.operationsAttendanceTrendChart);

    if (el.operationsAttendanceHistoryBody) {
      if (!rows.length) {
        renderEmpty(
          el.operationsAttendanceHistoryBody,
          5,
          attendanceData?.unavailable ? attendanceData?.error || "Attendance history is unavailable." : "No attendance history yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsAttendanceHistoryBody,
          rows.slice(0, 16).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row?.serviceName || "No linked service"));
            tr.appendChild(createTableCell(formatDateOnly(row?.serviceDate)));
            tr.appendChild(createTableCell(formatCount(row?.totalAttendance || 0)));
            tr.appendChild(createTableCell(formatCount(row?.firstTimeGuests || 0)));
            tr.appendChild(createTableCell(formatDate(row?.updatedAt || row?.createdAt)));
            return tr;
          })
        );
      }
    }

    if (!String(el.operationsAttendanceDateInput?.value || "").trim()) {
      syncOperationsAttendanceFromService({ forceDate: true });
    }
    syncOperationsAttendanceTotalFromBreakdown();
  }

  async function submitOperationsAttendance(event) {
    event.preventDefault();
    const serviceId = String(el.operationsAttendanceServiceSelect?.value || "").trim();
    const serviceDate = String(el.operationsAttendanceDateInput?.value || "").trim();
    const totalAttendance = Number(el.operationsAttendanceTotalInput?.value || 0);
    const adultsCount = Number(el.operationsAttendanceAdultsInput?.value || 0);
    const youthCount = Number(el.operationsAttendanceYouthInput?.value || 0);
    const childrenCount = Number(el.operationsAttendanceChildrenInput?.value || 0);
    const firstTimeGuests = Number(el.operationsAttendanceGuestsInput?.value || 0);
    const notes = String(el.operationsAttendanceNotesInput?.value || "").trim();

    if (!serviceDate) {
      toast("Service date is required.", "error");
      return;
    }
    if (![totalAttendance, adultsCount, youthCount, childrenCount, firstTimeGuests].every((value) => Number.isFinite(value) && value >= 0)) {
      toast("Attendance values must be zero or greater.", "error");
      return;
    }

    const body = {
      serviceDate,
      totalAttendance,
      adultsCount,
      youthCount,
      childrenCount,
      firstTimeGuests,
    };
    if (serviceId) body.serviceId = serviceId;
    if (notes) body.notes = notes;

    const submitter = event.submitter || el.operationsAttendanceSubmitBtn || null;
    setBusy(submitter, true, "Saving...", "Save attendance");
    try {
      const result = await apiRequest("/api/admin/operations/attendance", {
        method: "POST",
        body,
      });
      const savedRow = result?.row || null;
      if (savedRow?.id) {
        const existingRows = Array.isArray(state.operationsAttendanceRows) ? state.operationsAttendanceRows : [];
        state.operationsAttendanceRows = [
          savedRow,
          ...existingRows.filter((row) => String(row?.id || "") !== String(savedRow.id || "")),
        ];
      }
      const selectedServiceRow = findOperationsServiceRow(serviceId);
      const matchedServiceRow =
        selectedServiceRow ||
        (Array.isArray(state.operationsServiceRows)
          ? state.operationsServiceRows.find((row) => attendanceRowMatchesOperationsService(savedRow, row))
          : null);
      const matchedServiceId = String(savedRow?.serviceId || matchedServiceRow?.id || "").trim();
      if (matchedServiceId) {
        state.operationsDesk.serviceId = matchedServiceId;
        state.operationsServiceRows = (Array.isArray(state.operationsServiceRows) ? state.operationsServiceRows : []).map((row) =>
          String(row?.id || "") === matchedServiceId
            ? {
                ...row,
                attendanceChildrenCount: Number(savedRow?.childrenCount || 0),
                attendanceTotal: Number(savedRow?.totalAttendance || 0),
              }
            : row
        );
      }
      if (attendanceRowMatchesOperationsService(savedRow, currentOperationsDeskServiceRow())) {
        state.operationsDesk.liveData = Object.assign({}, state.operationsDesk.liveData || {}, {
          summary: Object.assign({}, state.operationsDesk?.liveData?.summary || {}, {
            attendanceChildrenCount: Number(savedRow?.childrenCount || 0),
            attendanceTotal: Number(savedRow?.totalAttendance || 0),
          }),
        });
      }
      syncOperationsServicesSummaryCard();
      toast("Attendance saved.", "success");
      resetOperationsAttendanceForm();
      await loadOperationsWorkspace({ view: "attendance" });
    } finally {
      setBusy(submitter, false, "Saving...", "Save attendance");
    }
  }

  function renderOperationsInsights(insightsData, attendanceData = null) {
    const overview = insightsData?.overview || {};
    const attendanceSummary = attendanceData?.summary || {};
    const weeklyTrend = Array.isArray(insightsData?.weeklyTrend) ? insightsData.weeklyTrend : [];
    const atRiskMembers = Array.isArray(insightsData?.atRiskMembers) ? insightsData.atRiskMembers : [];
    const currentWeek = weeklyTrend.length ? weeklyTrend[weeklyTrend.length - 1] : null;
    const previousWeek = weeklyTrend.length > 1 ? weeklyTrend[weeklyTrend.length - 2] : null;
    const attendanceHistoryRows = operationsAttendanceHistoryRows(attendanceData, {
      trend: {
        weeks: weeklyTrend.map((row) => ({
          weekStart: row?.weekStart || null,
          attendance: Number(row?.uniqueAttendees || 0),
        })),
      },
    });
    const currentAttendanceRow = attendanceHistoryRows[0] || null;
    const previousAttendanceRow = attendanceHistoryRows[1] || null;
    const summaryAttendanceValue = Number(attendanceSummary?.latestAttendance);
    const currentAttendanceValue =
      Number.isFinite(summaryAttendanceValue) && summaryAttendanceValue > 0
        ? summaryAttendanceValue
        : currentAttendanceRow?.totalAttendance != null
          ? currentAttendanceRow.totalAttendance
          : Number(currentWeek?.uniqueAttendees || overview.uniqueAttendees || 0);
    const previousAttendanceValue =
      previousAttendanceRow?.totalAttendance != null
        ? previousAttendanceRow.totalAttendance
        : previousWeek?.uniqueAttendees != null
          ? Number(previousWeek.uniqueAttendees || 0)
          : null;
    const currentFirstTimeGuests =
      currentAttendanceRow?.firstTimeGuests != null
        ? currentAttendanceRow.firstTimeGuests
        : Number(currentWeek?.firstTimeVisitors || overview.firstTimeVisitors || 0);
    const returningVisitorsValue = Number(currentWeek?.returningVisitors || overview.returningVisitors || 0);
    const attendanceDelta = previousAttendanceValue == null ? null : calculatePercentDelta(currentAttendanceValue, previousAttendanceValue);
    const avgAttendance =
      Number(attendanceSummary?.avgLast8Services || 0) ||
      (weeklyTrend.length
        ? Math.round(weeklyTrend.reduce((sum, r) => sum + Number(r?.uniqueAttendees || 0), 0) / weeklyTrend.length)
        : 0);
    const avgFirstTime = weeklyTrend.length
      ? Math.round(weeklyTrend.reduce((sum, r) => sum + Number(r?.firstTimeVisitors || 0), 0) / weeklyTrend.length)
      : 0;
    const attendanceTrendByWeek = new Map();
    attendanceHistoryRows.forEach((row) => {
      const weekKey = weekStartFromIsoDate(row?.serviceDate);
      if (!weekKey) return;
      const current = attendanceTrendByWeek.get(weekKey) || { attendance: 0, firstTimeGuests: 0 };
      current.attendance += Number(row?.totalAttendance || 0);
      current.firstTimeGuests += Number(row?.firstTimeGuests || 0);
      attendanceTrendByWeek.set(weekKey, current);
    });

    if (el.operationsInsightsAvgAttendance) {
      el.operationsInsightsAvgAttendance.textContent = formatCount(avgAttendance);
    }
    if (el.operationsInsightsAvgFirstTime) {
      el.operationsInsightsAvgFirstTime.textContent = formatCount(avgFirstTime);
    }
    if (el.operationsInsightsReturning) {
      el.operationsInsightsReturning.textContent = formatCount(returningVisitorsValue);
    }
    if (el.operationsInsightsAttendanceDelta) {
      el.operationsInsightsAttendanceDelta.textContent = attendanceDelta === null ? "n/a" : formatPercentChange(attendanceDelta);
    }
    if (el.operationsInsightsRetention) {
      el.operationsInsightsRetention.textContent = `${Number(overview.retentionRatePct || 0).toFixed(1)}%`;
    }
    if (el.operationsInsightsParticipation) {
      el.operationsInsightsParticipation.textContent = `${Number(currentWeek?.donorParticipationRatePct || 0).toFixed(1)}%`;
    }
    if (el.operationsInsightsGiving) {
      el.operationsInsightsGiving.textContent = formatMoney(currentWeek?.givingAmount || 0);
    }

    if (el.operationsInsightsMeta) {
      const parts = [];
      if (insightsData?.unavailable) {
        parts.push(insightsData?.error || "Insights are unavailable right now.");
      } else {
        parts.push("Patterns in attendance, engagement, and pastoral care that help you lead.");
        parts.push(`Last ${formatCount(overview.weeks || 8)} week(s) loaded.`);
      }
      el.operationsInsightsMeta.textContent = parts.join(" ");
    }

    if (el.operationsInsightsFocusTitle || el.operationsInsightsFocusMeta || el.operationsInsightsFocusBadge || el.operationsInsightsFocusContext) {
      let title = "Review this week's ministry movement";
      let meta = "Use these signals to decide whether the next step belongs in Care or Comms.";
      let context = "No growth summary yet.";
      let badgeLabel = "Growth active";
      let badgeClass = "pending";
      if (insightsData?.unavailable) {
        title = "Growth insights are unavailable right now";
        meta = "Refresh this tab or return to Care and Comms while the Growth feed catches up.";
        context = insightsData?.error || "Growth signals are unavailable.";
        badgeLabel = "Unavailable";
        badgeClass = "failed";
      } else if (atRiskMembers.length) {
        title = "Follow up with members at risk of drifting";
        meta = "Care should move first when attendance is softening or people have not been seen recently.";
        context = `${formatCount(atRiskMembers.length)} at-risk member(s) flagged over the last ${formatCount(overview.weeks || 8)} week(s).`;
        badgeLabel = "Attention needed";
        badgeClass = "failed";
      } else if (attendanceDelta !== null && attendanceDelta < 0) {
        title = "Attendance dipped from the previous week";
        meta = "Use this view to spot the change, then move into Care or Comms to act on it.";
        context = `${formatPercentChange(attendanceDelta)} from last week. Retention is ${Number(overview.retentionRatePct || 0).toFixed(1)}%.`;
        badgeLabel = "Watch closely";
        badgeClass = "pending";
      } else if (currentFirstTimeGuests > 0) {
        title = "New people arrived this week";
        meta = "Comms should pick up the visitor side quickly so first-time guests are not left waiting.";
        context = `${formatCount(currentFirstTimeGuests)} first-time visitor(s) and ${formatCount(returningVisitorsValue)} returning guest(s) this week.`;
        badgeLabel = "Comms ready";
        badgeClass = "paid";
      } else if (weeklyTrend.length) {
        title = "Growth looks steady this week";
        meta = "Keep an eye on recent services here, then move into Care only when a real signal needs follow-up.";
        context = `${formatCount(currentAttendanceValue)} attendees and ${Number(currentWeek?.donorParticipationRatePct || 0).toFixed(1)}% donor participation this week.`;
        badgeLabel = "Steady week";
        badgeClass = "paid";
      }
      if (el.operationsInsightsFocusTitle) el.operationsInsightsFocusTitle.textContent = title;
      if (el.operationsInsightsFocusMeta) el.operationsInsightsFocusMeta.textContent = meta;
      if (el.operationsInsightsFocusContext) el.operationsInsightsFocusContext.textContent = context;
      if (el.operationsInsightsFocusBadge) {
        el.operationsInsightsFocusBadge.className = `badge operations-insights-badge ${badgeClass}`;
        el.operationsInsightsFocusBadge.textContent = badgeLabel;
      }
    }

    if (el.operationsInsightsTrendBody) {
      if (!weeklyTrend.length) {
        renderEmpty(
          el.operationsInsightsTrendBody,
          5,
          insightsData?.unavailable ? insightsData?.error || "Insights are unavailable." : "No weekly insight trend yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsInsightsTrendBody,
          weeklyTrend.slice(-8).reverse().map((row) => {
            const tr = document.createElement("tr");
            const attendanceWeek = attendanceTrendByWeek.get(String(row?.weekStart || "").trim()) || null;
            const attendeesValue =
              attendanceWeek && Number.isFinite(Number(attendanceWeek.attendance))
                ? Number(attendanceWeek.attendance || 0)
                : Number(row?.uniqueAttendees || 0);
            const firstTimeValue =
              attendanceWeek && Number.isFinite(Number(attendanceWeek.firstTimeGuests))
                ? Number(attendanceWeek.firstTimeGuests || 0)
                : Number(row?.firstTimeVisitors || 0);
            tr.appendChild(createTableCell(formatDateOnly(row.weekStart)));
            tr.appendChild(createTableCell(formatCount(attendeesValue)));
            tr.appendChild(createTableCell(formatCount(firstTimeValue)));
            tr.appendChild(createTableCell(formatCount(row.donorCount || 0)));
            tr.appendChild(createTableCell(formatMoney(row.givingAmount || 0)));
            return tr;
          })
        );
      }
    }

    if (el.operationsInsightsRiskBody) {
      if (!atRiskMembers.length) {
        renderEmpty(
          el.operationsInsightsRiskBody,
          4,
          insightsData?.unavailable ? insightsData?.error || "Risk signals are unavailable." : "No high-risk members flagged right now."
        );
      } else {
        renderRowsWithFragment(
          el.operationsInsightsRiskBody,
          atRiskMembers.slice(0, 8).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.fullName || row.memberId || "Member"));
            tr.appendChild(createTableCell(formatDateOnly(row.lastServiceDate)));
            tr.appendChild(createTableCell(`${Number(row.attendanceDropPct || 0).toFixed(0)}%`));
            const riskTd = document.createElement("td");
            riskTd.appendChild(createBadgeNode(riskBadgeClass(row.riskBand), String(row.riskBand || "LOW")));
            tr.appendChild(riskTd);
            return tr;
          })
        );
      }
    }
  }

  function renderOperationsServices(servicesData) {
    const services = Array.isArray(servicesData?.services) ? servicesData.services : [];
    const todayIso = isoTodayLocal();
    const upcomingRows = services
      .filter((row) => String(row?.serviceDate || "") >= todayIso)
      .sort((a, b) => String(a?.serviceDate || "").localeCompare(String(b?.serviceDate || "")));
    const recentRows = services
      .filter((row) => String(row?.serviceDate || "") < todayIso)
      .sort((a, b) => String(b?.serviceDate || "").localeCompare(String(a?.serviceDate || "")));
    const orderedRows = upcomingRows.concat(recentRows);
    const openRows = services.filter((row) => row?.checkInOpen);
    state.operationsServiceRows = orderedRows;

    if (el.operationsServicesMeta) {
      const parts = [];
      if (servicesData?.unavailable) {
        parts.push(servicesData?.error || "Services are unavailable right now.");
      } else {
        parts.push(`${formatCount(upcomingRows.length)} upcoming service(s).`);
        parts.push(`${formatCount(openRows.length)} service(s) open for check-in.`);
        parts.push("Review the desk at a glance, then open advanced tools only when the team needs them.");
      }
      el.operationsServicesMeta.textContent = parts.join(" ");
    }

    if (el.operationsServicesCount) {
      el.operationsServicesCount.textContent = `${formatCount(orderedRows.length)} total`;
    }

    if (!state.operationsDesk.serviceId && orderedRows.length) {
      state.operationsDesk.serviceId = String(orderedRows[0]?.id || "").trim();
    }
    renderOperationsDeskUi();
    if (state.currentTab === "operations" && state.operationsView === "services") {
      void loadOperationsDeskLiveData(state.operationsDesk.serviceId || orderedRows[0]?.id || "");
      if (normalizeCheckInDeskMode(state.operationsDesk.mode) === "event" && !state.operationsDesk.eventsLoading) {
        void loadOperationsDeskEvents();
      }
      if (normalizeCheckInDeskMode(state.operationsDesk.mode) === "kids" && !state.operationsDesk.kidsCheckInsLoading) {
        void loadOperationsDeskKidsCheckIns(state.operationsDesk.serviceId || orderedRows[0]?.id || "");
      }
    }

    if (el.operationsServicesBody) {
      if (!orderedRows.length) {
        renderEmpty(
          el.operationsServicesBody,
          5,
          servicesData?.unavailable ? servicesData?.error || "Services are unavailable." : "No services available yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsServicesBody,
          orderedRows.map((row) => {
            const tr = document.createElement("tr");
            const serviceStatus = churchLifeServiceStatus(row);
            const dateValue = row?.serviceDate ? new Date(row.serviceDate) : null;
            const dayLabel =
              dateValue && !Number.isNaN(dateValue.getTime())
                ? dateValue.toLocaleDateString(undefined, { weekday: "long" })
                : "-";
            const startTime = toTimeInputValue(row?.startsAt || row?.startTime || row?.serviceTime);
            const endTime = toTimeInputValue(row?.endsAt);
            const timeLabel = startTime && endTime ? `${startTime} - ${endTime}` : startTime || endTime || "-";
            const checkInLabel = row?.checkInOpen ? "Enabled" : "Disabled";
            const checkInTone = row?.checkInOpen ? "paid" : "pending";
            tr.appendChild(createTableCell(row.serviceName || "Service"));
            tr.appendChild(createTableCell(dayLabel));
            tr.appendChild(createTableCell(timeLabel));
            const checkInTd = document.createElement("td");
            checkInTd.appendChild(createBadgeNode(checkInTone, checkInLabel));
            tr.appendChild(checkInTd);
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(serviceStatus.tone), serviceStatus.label));
            tr.appendChild(statusTd);
            return tr;
          })
        );
      }
    }

    syncOperationsServicesSummaryCard();
  }

  function formatFollowupTypeLabel(value) {
    const key = String(value || "").trim().toUpperCase();
    const labels = {
      MANUAL: "Manual",
      FIRST_TIME_VISITOR: "First-time visitor",
      MISSED_THREE_WEEKS: "Missed 3 weeks",
      AT_RISK_PREDICTED: "At risk",
    };
    if (labels[key]) return labels[key];
    return key
      ? key
          .toLowerCase()
          .split("_")
          .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
          .join(" ")
      : "Follow-up";
  }

  function followupAudienceLabel(row) {
    return row?.isVisitorProfile ? "Visitor" : "Member";
  }

  function followupTaskSummary(row) {
    const total = Number(row?.taskCount || 0);
    const done = Number(row?.tasksDone || 0);
    if (!total) return "No tasks added yet.";
    if (done >= total) return `${formatCount(total)} of ${formatCount(total)} tasks completed.`;
    return `${formatCount(done)} of ${formatCount(total)} tasks completed.`;
  }

  function formatFollowupDueState(value, status) {
    if (isDoneLikeStatus(status)) {
      return { label: "Completed", tone: "done" };
    }
    if (!value) {
      return { label: "No due date", tone: "planned" };
    }
    const due = new Date(value);
    if (Number.isNaN(due.getTime())) {
      return { label: "Due date set", tone: "planned" };
    }

    const now = new Date();
    const startToday = new Date(now.getFullYear(), now.getMonth(), now.getDate());
    const startTomorrow = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 1);
    const startInThreeDays = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 4);

    if (due < startToday) return { label: "Overdue", tone: "overdue" };
    if (due < startTomorrow) return { label: "Due today", tone: "today" };
    if (due < startInThreeDays) return { label: "Due soon", tone: "soon" };
    return { label: "Planned ahead", tone: "planned" };
  }

  function truncateWorkspaceCopy(value, limit = 120) {
    const text = String(value || "")
      .replace(/\|\s*\[AUTO_RULE:[^\]]+\]\s*/gi, " ")
      .replace(/\[AUTO_RULE:[^\]]+\]/gi, " ")
      .replace(/\s{2,}/g, " ")
      .trim();
    if (!text) return "";
    if (text.length <= limit) return text;
    return `${text.slice(0, Math.max(0, limit - 1)).trimEnd()}...`;
  }

  function joinWorkspaceBits(values = []) {
    return values.map((value) => String(value || "").trim()).filter(Boolean).join(" | ");
  }

  function formatOperationsFollowupAddress(profile) {
    if (!profile) return "";
    return joinWorkspaceBits([
      profile.addressLine1 || "",
      profile.addressLine2 || "",
      profile.suburb || "",
      profile.city || "",
      profile.province || "",
      profile.postalCode || "",
      profile.country || "",
    ]);
  }

  function formatOperationsFollowupSummaryList(items = []) {
    const rows = items
      .filter((item) => String(item?.value || "").trim())
      .map(
        (item) => `
          <div class="operations-followup-detail-fact">
            <dt>${escapeHtml(item.label || "")}</dt>
            <dd>${escapeHtml(item.value || "")}</dd>
          </div>
        `
      )
      .join("");
    if (!rows) {
      return `<p class="meta-line">No additional details on this record yet.</p>`;
    }
    return `<dl class="operations-followup-detail-facts">${rows}</dl>`;
  }

  function formatOperationsFollowupChildren(children = []) {
    const activeChildren = children.filter((row) => row?.active !== false);
    if (!activeChildren.length) return `<p class="meta-line">No children linked on this record.</p>`;
    return `
      <ul class="operations-followup-detail-list">
        ${activeChildren
          .slice(0, 5)
          .map((row) => {
            const meta = joinWorkspaceBits([
              row.relationship ? labelizeToken(row.relationship, "") : "",
              row.schoolGrade || "",
              row.dateOfBirth ? formatDateOnly(row.dateOfBirth) : "",
            ]);
            return `
              <li>
                <strong>${escapeHtml(row.childName || row.childMemberName || "Child")}</strong>
                ${meta ? `<span>${escapeHtml(meta)}</span>` : ""}
              </li>
            `;
          })
          .join("")}
      </ul>
    `;
  }

  function formatPeopleMemberChildren(children = []) {
    const activeChildren = children.filter((row) => row?.active !== false);
    if (!activeChildren.length) return `<p class="meta-line">No household children linked to this member record yet.</p>`;
    return `
      <ul class="operations-followup-detail-list">
        ${activeChildren
          .slice(0, 8)
          .map((row) => {
            const meta = joinWorkspaceBits([
              row.relationship ? labelizeToken(row.relationship, "") : "",
              row.schoolGrade || "",
              row.dateOfBirth ? formatDateOnly(row.dateOfBirth) : "",
            ]);
            return `
              <li>
                <strong>${escapeHtml(row.childName || row.childMemberName || "Child")}</strong>
                ${meta ? `<span>${escapeHtml(meta)}</span>` : ""}
              </li>
            `;
          })
          .join("")}
      </ul>
    `;
  }

  function formatOperationsFollowupRelationships(relationships = []) {
    const activeRelationships = relationships.filter((row) => row?.active !== false);
    if (!activeRelationships.length) return `<p class="meta-line">No extra family relationships on record.</p>`;
    return `
      <ul class="operations-followup-detail-list">
        ${activeRelationships
          .slice(0, 5)
          .map((row) => {
            const related = row?.relatedMember || {};
            const meta = joinWorkspaceBits([
              row.relationshipType ? labelizeToken(row.relationshipType, "") : "",
              related.phone || "",
              related.email || "",
            ]);
            return `
              <li>
                <strong>${escapeHtml(related.fullName || related.memberId || "Family member")}</strong>
                ${meta ? `<span>${escapeHtml(meta)}</span>` : ""}
              </li>
            `;
          })
          .join("")}
      </ul>
    `;
  }

  function formatOperationsFollowupActivity(record) {
    const attendanceRows = Array.isArray(record?.attendance) ? record.attendance : [];
    const latestAttendance = attendanceRows[0] || null;
    const latestAttendanceLabel = latestAttendance
      ? joinWorkspaceBits([
          latestAttendance.serviceName || "",
          latestAttendance.serviceDate ? formatDateOnly(latestAttendance.serviceDate) : "",
          latestAttendance.checkedInAt ? "Checked in" : latestAttendance.apologyStatus ? labelizeToken(latestAttendance.apologyStatus, "") : "",
        ])
      : "";
    const openFollowups = Array.isArray(record?.followups)
      ? record.followups.filter((row) => !isDoneLikeStatus(row?.status)).length
      : null;
    const givingSummary = record?.giving?.summary || {};
    return formatOperationsFollowupSummaryList([
      { label: "Latest attendance", value: latestAttendanceLabel || "No attendance context yet" },
      { label: "Open follow-ups", value: openFollowups != null ? formatCount(openFollowups) : "" },
      { label: "Giving total", value: Number.isFinite(Number(givingSummary?.totalAmount)) ? formatMoney(givingSummary.totalAmount) : "" },
      { label: "Last gift", value: givingSummary?.lastGiftAt ? formatDate(givingSummary.lastGiftAt) : "" },
    ]);
  }

  function currentOperationsFollowupRow() {
    return state.operationsFollowupRows.find((row) => String(row?.id || "") === String(state.operationsFollowupSelectedId || "")) || null;
  }

  function rerenderOperationsFollowupsFromState() {
    renderOperationsFollowups(
      state.operationsFollowupsData || { followups: [] },
      state.operationsAutoFollowupsPreview || { firstTimeVisitors: [], missedThreeWeeks: [], atRiskPredicted: [], meta: {} }
    );
  }

  function setOperationsFollowupFilter(filterName) {
    const nextFilter = ["OPEN", "CLOSED", "ALL"].includes(String(filterName || "").toUpperCase())
      ? String(filterName || "").toUpperCase()
      : "OPEN";
    state.operationsFollowupFilter = nextFilter;
    state.operationsFollowupPage = 1;
    state.operationsFollowupSelectedId = "";
    state.operationsFollowupLastClosedRecord = null;
    rerenderOperationsFollowupsFromState();
  }

  function renderLastClosedFollowupDetail() {
    const row = state.operationsFollowupLastClosedRecord || null;
    if (!row) {
      renderOperationsFollowupDetail(null);
      return;
    }
    if (!row?.memberPk || row?.isVisitorProfile) {
      renderOperationsFollowupDetail(row);
      return;
    }
    const cacheKey = String(row.memberPk || "").trim();
    const cached = state.operationsFollowupRecordCache[cacheKey];
    if (cached && !cached.loading) {
      renderOperationsFollowupDetail(row, cached);
      return;
    }
    renderOperationsFollowupDetail(row);
  }

  function followupMemberKey(row) {
    return String(row?.memberPk || row?.memberId || row?.personName || "").trim();
  }

  function selectedFollowupMemberKey() {
    return followupMemberKey(currentOperationsFollowupRow());
  }

  function buildOperationsFollowupMemberRows(followups = []) {
    const memberMap = new Map();
    followups.forEach((row) => {
      if (row?.isVisitorProfile) return;
      const key = followupMemberKey(row);
      if (!key) return;
      const existing = memberMap.get(key) || {
        key,
        memberPk: row?.memberPk || null,
        memberId: row?.memberId || null,
        personName: row?.personName || row?.memberId || "Member",
        contactLine: formatContactLine(row?.memberPhone, row?.memberEmail),
        openCount: 0,
        urgentCount: 0,
        nextDueAt: null,
        rows: [],
      };
      existing.rows.push(row);
      if (!isDoneLikeStatus(row?.status)) {
        existing.openCount += 1;
        if (["URGENT", "HIGH"].includes(String(row?.priority || "").toUpperCase())) {
          existing.urgentCount += 1;
        }
        const dueAt = row?.dueAt || row?.createdAt || null;
        if (dueAt && (!existing.nextDueAt || new Date(dueAt).getTime() < new Date(existing.nextDueAt).getTime())) {
          existing.nextDueAt = dueAt;
        }
      }
      if (!existing.contactLine) {
        existing.contactLine = formatContactLine(row?.memberPhone, row?.memberEmail);
      }
      memberMap.set(key, existing);
    });
    return Array.from(memberMap.values()).sort((a, b) => {
      const aUrgent = Number(a.urgentCount || 0);
      const bUrgent = Number(b.urgentCount || 0);
      if (bUrgent !== aUrgent) return bUrgent - aUrgent;
      const aOpen = Number(a.openCount || 0);
      const bOpen = Number(b.openCount || 0);
      if (bOpen !== aOpen) return bOpen - aOpen;
      return String(a.personName || "").localeCompare(String(b.personName || ""));
    });
  }

  function updateOperationsFollowupRowSelection() {
    if (!el.operationsFollowupsBody) return;
    Array.from(el.operationsFollowupsBody.querySelectorAll("tr[data-followup-id]")).forEach((rowEl) => {
      const active = String(rowEl.getAttribute("data-followup-id") || "") === String(state.operationsFollowupSelectedId || "");
      rowEl.classList.toggle("is-selected", active);
      rowEl.setAttribute("aria-selected", active ? "true" : "false");
    });
  }

  function updateOperationsFollowupMemberSelection() {
    if (!el.operationsFollowupMembersBody) return;
    const currentKey = selectedFollowupMemberKey();
    Array.from(el.operationsFollowupMembersBody.querySelectorAll("tr[data-followup-member-key]")).forEach((rowEl) => {
      const active = String(rowEl.getAttribute("data-followup-member-key") || "") === currentKey;
      rowEl.classList.toggle("is-selected", active);
      rowEl.setAttribute("aria-selected", active ? "true" : "false");
    });
  }

  function renderOperationsFollowupDetail(row, detailState = {}) {
    if (!el.operationsFollowupDetailBody) return;
    const canOpenPeople = !!row?.memberPk && isTabAllowed("members");
    const canCloseFollowup = !!row?.id && !isDoneLikeStatus(row?.status);
    if (el.operationsFollowupCloseBtn) {
      el.operationsFollowupCloseBtn.classList.toggle("hidden", !canCloseFollowup);
      el.operationsFollowupCloseBtn.disabled = !canCloseFollowup;
      el.operationsFollowupCloseBtn.textContent = isCommunicationsTab() ? "Close follow-up" : "Close case";
    }
    if (el.operationsFollowupOpenPeopleBtn) {
      el.operationsFollowupOpenPeopleBtn.classList.toggle("hidden", !canOpenPeople);
      el.operationsFollowupOpenPeopleBtn.disabled = !canOpenPeople;
    }

    if (!row) {
      if (el.operationsFollowupDetailTitle) el.operationsFollowupDetailTitle.textContent = "Selected care record";
      if (el.operationsFollowupDetailMeta) {
        el.operationsFollowupDetailMeta.textContent =
          "Select a follow-up row to see the member or visitor context needed for action.";
      }
      el.operationsFollowupDetailBody.classList.add("empty-state");
      el.operationsFollowupDetailBody.textContent =
        "Select a follow-up row to load member contact, family, and care context here.";
      return;
    }

    const isVisitor = row?.isVisitorProfile || !row?.memberPk;
    const detailTitle = row?.personName || row?.visitorName || row?.memberId || row?.title || "Care record";
    const metaLine = joinWorkspaceBits([
      formatFollowupTypeLabel(row?.followupType),
      labelizeToken(row?.status, "Open"),
      row?.dueAt ? `Due ${formatDate(row.dueAt)}` : "",
      row?.serviceName || "",
      row?.serviceDate ? formatDateOnly(row.serviceDate) : "",
    ]);
    if (el.operationsFollowupDetailTitle) {
      el.operationsFollowupDetailTitle.textContent = isVisitor ? `${detailTitle} visitor context` : `${detailTitle} member context`;
    }
    if (el.operationsFollowupDetailMeta) {
      el.operationsFollowupDetailMeta.textContent =
        metaLine || "Use this context to call, message, or prepare the next follow-up step.";
    }

    if (detailState?.loading) {
      el.operationsFollowupDetailBody.classList.remove("empty-state");
      el.operationsFollowupDetailBody.replaceChildren(createMetaLineNode("Loading member detail..."));
      return;
    }

    const baseContact = isVisitor
      ? formatContactLine(row?.visitorContact)
      : formatContactLine(row?.memberPhone, row?.memberEmail);
    const contextLine = joinWorkspaceBits([
      row?.serviceName || "",
      row?.campusName || "",
      row?.serviceDate ? formatDateOnly(row.serviceDate) : "",
    ]);
    const notesLine = truncateWorkspaceCopy(row?.notes || row?.details || "", 220);

    if (isVisitor) {
      el.operationsFollowupDetailBody.classList.remove("empty-state");
      const grid = document.createElement("div");
      grid.className = "operations-followup-detail-grid";
      grid.appendChild(
        createOperationsFollowupDetailSection(
          "Visitor",
          createSummaryListNode([
            { label: "Name", value: row?.visitorName || row?.personName || "Visitor" },
            { label: "Contact", value: baseContact || "No contact details on this record" },
            { label: "Date of birth", value: row?.visitorDateOfBirth ? formatDateOnly(row.visitorDateOfBirth) : "" },
          ])
        )
      );
      grid.appendChild(
        createOperationsFollowupDetailSection(
          "Visit context",
          createSummaryListNode([
            { label: "Address", value: row?.visitorAddress || "" },
            { label: "Came with", value: row?.visitorCameWith || "" },
            { label: "Heard about us via", value: row?.visitorHeardAbout || "" },
            { label: "Service", value: contextLine || "" },
          ])
        )
      );
      grid.appendChild(
        createOperationsFollowupDetailSection(
          "Care context",
          createSummaryListNode([
            { label: "Title", value: row?.title || formatFollowupTypeLabel(row?.followupType) },
            { label: "Assigned to", value: row?.assignedMemberName || "Unassigned" },
            { label: "Notes", value: notesLine || "No notes on this follow-up yet." },
          ]),
          "operations-followup-detail-section-wide"
        )
      );
      el.operationsFollowupDetailBody.replaceChildren(grid);
      return;
    }

    if (detailState?.unavailable || !detailState?.record) {
      el.operationsFollowupDetailBody.classList.remove("empty-state");
      const grid = document.createElement("div");
      grid.className = "operations-followup-detail-grid";
      grid.appendChild(
        createOperationsFollowupDetailSection(
          "Member",
          createSummaryListNode([
            { label: "Member ID", value: row?.memberId || "" },
            { label: "Contact", value: baseContact || "No contact details available in this role" },
            { label: "Service", value: contextLine || "" },
          ])
        )
      );
      grid.appendChild(
        createOperationsFollowupDetailSection(
          "Care context",
          createSummaryListNode([
            { label: "Title", value: row?.title || formatFollowupTypeLabel(row?.followupType) },
            { label: "Assigned to", value: row?.assignedMemberName || "Unassigned" },
            { label: "Notes", value: notesLine || "No notes on this follow-up yet." },
            { label: "Member detail", value: memberDetailUnavailableMessage(detailState?.error, "Full member profile is unavailable right now.") },
          ]),
          "operations-followup-detail-section-wide"
        )
      );
      el.operationsFollowupDetailBody.replaceChildren(grid);
      return;
    }

    const record = detailState.record || {};
    const member = record.member || {};
    const profile = record.profile || {};
    const family = record.family || {};
    const children = Array.isArray(family.children) ? family.children : [];
    const relationships = Array.isArray(family.relationships) ? family.relationships : [];
    const contactLine = formatContactLine(member.phone, member.email);
    const extendedContactLine = formatContactLine(profile.whatsappNumber, profile.alternatePhone);
    const householdLine = joinWorkspaceBits([
      profile.householdName || "",
      profile.householdRole ? labelizeToken(profile.householdRole, "") : "",
    ]);
    const addressLine = formatOperationsFollowupAddress(profile);

    el.operationsFollowupDetailBody.classList.remove("empty-state");
    const grid = document.createElement("div");
    grid.className = "operations-followup-detail-grid";
    grid.appendChild(
      createOperationsFollowupDetailSection(
        "Member",
        createSummaryListNode([
          { label: "Member ID", value: member.memberId || row?.memberId || "" },
          { label: "Role", value: member.role ? labelizeToken(member.role, "") : "" },
          { label: "Date of birth", value: member.dateOfBirth ? formatDateOnly(member.dateOfBirth) : "" },
          { label: "Household", value: householdLine || "" },
        ])
      )
    );
    grid.appendChild(
      createOperationsFollowupDetailSection(
        "Contact",
        createSummaryListNode([
          { label: "Primary contact", value: contactLine || baseContact || "No contact details on record" },
          { label: "WhatsApp / alternate", value: extendedContactLine || "" },
          { label: "Emergency contact", value: formatContactLine(profile.emergencyContactName, profile.emergencyContactPhone) || "" },
        ])
      )
    );
    grid.appendChild(
      createOperationsFollowupDetailSection(
        "Location",
        createSummaryListNode([
          { label: "Address", value: addressLine || "No address on record" },
          { label: "Area", value: joinWorkspaceBits([profile.suburb || "", profile.city || "", profile.province || ""]) || "" },
        ])
      )
    );
    grid.appendChild(
      createOperationsFollowupDetailSection(
        "Family",
        [
          createPeopleMemberChildrenNode(children),
          createOperationsFollowupRelationshipsNode(relationships),
        ]
      )
    );
    grid.appendChild(
      createOperationsFollowupDetailSection(
        "Care context",
        createSummaryListNode([
          { label: "Title", value: row?.title || formatFollowupTypeLabel(row?.followupType) },
          { label: "Assigned to", value: row?.assignedMemberName || "Unassigned" },
          { label: "Service", value: contextLine || "" },
          { label: "Notes", value: notesLine || "No notes on this follow-up yet." },
        ])
      )
    );
    grid.appendChild(createOperationsFollowupDetailSection("Recent activity", createOperationsFollowupActivityNode(record)));
    el.operationsFollowupDetailBody.replaceChildren(grid);
  }

  async function syncOperationsFollowupDetail() {
    const row = currentOperationsFollowupRow();
    if (!row) {
      renderOperationsFollowupDetail(null);
      return;
    }
    if (!row?.memberPk || row?.isVisitorProfile) {
      renderOperationsFollowupDetail(row);
      return;
    }

    const cacheKey = String(row.memberPk || "").trim();
    const cached = state.operationsFollowupRecordCache[cacheKey];
    if (cached && !cached.loading) {
      renderOperationsFollowupDetail(row, cached);
      return;
    }

    renderOperationsFollowupDetail(row, { loading: true });
    if (cached?.loading) return;
    state.operationsFollowupRecordCache[cacheKey] = { loading: true };

    const detailState = await loadMemberRecordDetail(row);
    state.operationsFollowupRecordCache[cacheKey] = detailState;

    const currentRow = currentOperationsFollowupRow();
    if (currentRow && String(currentRow.memberPk || "") === cacheKey) {
      renderOperationsFollowupDetail(currentRow, detailState);
    }
  }

  async function closeSelectedFollowup() {
    const row = currentOperationsFollowupRow();
    if (!row?.id) {
      toast("Select a care case first.", "info");
      return;
    }
    const confirmed = await confirmAction({
      title: isCommunicationsTab() ? "Close follow-up" : "Close care case",
      body: `Close ${row?.title || row?.personName || row?.visitorName || "this record"}?`,
      okLabel: "Close",
    });
    if (!confirmed) return;

    const button = el.operationsFollowupCloseBtn || null;
    try {
      setBusy(button, true, "Closing...", isCommunicationsTab() ? "Close follow-up" : "Close case");
      const data = await apiRequest(`/api/admin/church-life/followups/${encodeURIComponent(String(row.id))}`, {
        method: "PATCH",
        body: { status: "CLOSED" },
      });
      state.operationsFollowupLastClosedRecord = data?.followup || {
        ...row,
        status: "CLOSED",
        completedAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
      };
      state.operationsFollowupPinnedRecord = null;
      state.operationsFollowupSelectedId = "";
      toast(isCommunicationsTab() ? "Follow-up closed." : "Care case closed.", "success");
      await loadOperationsWorkspace({ view: "followups" });
    } finally {
      setBusy(button, false, "Closing...", isCommunicationsTab() ? "Close follow-up" : "Close case");
    }
  }

  async function openSelectedFollowupInPeople() {
    const row = currentOperationsFollowupRow();
    if (!row) {
      toast("Select a member follow-up first.", "info");
      return;
    }
    if (!row?.memberPk && !row?.memberId && !row?.personName) {
      toast("This care record is not linked to a member profile.", "info");
      return;
    }
    const searchValue = String(row?.memberId || row?.personName || row?.memberPhone || row?.memberEmail || "").trim();
    const selectedMemberId = String(row?.memberPk || "").trim();
    state.memberFilters.search = searchValue;
    state.memberFilters.role = "";
    state.selectedMemberId = selectedMemberId;
    state.pendingMemberRecordOpen = Boolean(selectedMemberId);
    if (el.memberSearchInput) el.memberSearchInput.value = searchValue;
    if (el.memberRoleSelect) el.memberRoleSelect.value = "";
    switchTab("members", true);
  }

  function renderOperationsFollowupMemberList(followupsData, followups) {
    if (el.operationsFollowupMembersMeta) {
      const memberRows = buildOperationsFollowupMemberRows(followups);
      el.operationsFollowupMembersMeta.textContent = followupsData?.unavailable
        ? followupsData?.error || "Member follow-up list is unavailable right now."
        : !memberRows.length
          ? "No member-linked follow-ups are active right now."
          : `${formatCount(memberRows.length)} church member(s) currently have follow-up context loaded here.`;
    }
    if (!el.operationsFollowupMembersBody) return;
    const memberRows = buildOperationsFollowupMemberRows(followups);
    if (!memberRows.length) {
      renderEmpty(
        el.operationsFollowupMembersBody,
        4,
        followupsData?.unavailable
          ? followupsData?.error || "Member follow-up list is unavailable."
          : "No church members are currently in the follow-up queue."
      );
      return;
    }
    renderRowsWithFragment(
      el.operationsFollowupMembersBody,
      memberRows.slice(0, 18).map((row) => {
        const tr = document.createElement("tr");
        tr.dataset.followupMemberKey = row.key;
        tr.tabIndex = 0;
        tr.setAttribute("aria-selected", "false");
        const nextDue = row.nextDueAt ? formatDate(row.nextDueAt) : "No due date";
        const metaLine = joinWorkspaceBits([
          row.memberId ? `Member ID ${row.memberId}` : "",
          row.urgentCount > 0 ? `${formatCount(row.urgentCount)} urgent` : "",
        ]);
        const nameTd = document.createElement("td");
        const cell = document.createElement("div");
        cell.className = "followup-queue-cell";
        const strong = document.createElement("strong");
        strong.className = "followup-queue-name";
        strong.textContent = row.personName || "Member";
        cell.appendChild(strong);
        if (metaLine) {
          const subline = document.createElement("div");
          subline.className = "followup-queue-subline";
          subline.textContent = metaLine;
          cell.appendChild(subline);
        }
        nameTd.appendChild(cell);
        tr.appendChild(nameTd);
        tr.appendChild(createTableCell(row.contactLine || "No contact details"));
        tr.appendChild(createTableCell(formatCount(row.openCount || 0)));
        tr.appendChild(createTableCell(nextDue));
        return tr;
      })
    );
    updateOperationsFollowupMemberSelection();
  }

  function renderOperationsFollowups(followupsData, autoPreviewData) {
    const visibleLimit = 12;
    const commsActive = isCommunicationsTab();
    const serverFollowups = Array.isArray(followupsData?.followups)
      ? followupsData.followups.filter(isCareFollowupSubjectVisible)
      : [];
    const pinnedFollowup = state.operationsFollowupPinnedRecord && String(state.operationsFollowupPinnedRecord?.id || "").trim()
      ? state.operationsFollowupPinnedRecord
      : null;
    const followups = serverFollowups.slice();
    if (pinnedFollowup) {
      const pinnedId = String(pinnedFollowup.id || "").trim();
      const existingIndex = followups.findIndex((row) => String(row?.id || "").trim() === pinnedId);
      if (existingIndex === -1) {
        followups.unshift(pinnedFollowup);
      } else {
        state.operationsFollowupPinnedRecord = null;
      }
    }
    const openRows = followups.filter((row) => !isDoneLikeStatus(row.status));
    const overdueRows = openRows.filter((row) => {
      const dueAt = row?.dueAt ? new Date(row.dueAt) : null;
      return dueAt && !Number.isNaN(dueAt.getTime()) && dueAt.getTime() < Date.now();
    });
    const mineRows = openRows.filter((row) => String(row?.assignedMemberId || "") === String(state.profile?.id || ""));
    const closedRows = followups.filter((row) => isDoneLikeStatus(row.status));
    const monthStart = new Date();
    monthStart.setDate(1);
    monthStart.setHours(0, 0, 0, 0);
    const nextMonthStart = new Date(monthStart);
    nextMonthStart.setMonth(nextMonthStart.getMonth() + 1);
    const closedThisMonthRows = closedRows.filter((row) => {
      const closedAt = row?.updatedAt || row?.doneAt || row?.closedAt || row?.completedAt || row?.createdAt;
      const closedDate = closedAt ? new Date(closedAt) : null;
      return closedDate && !Number.isNaN(closedDate.getTime()) && closedDate >= monthStart && closedDate < nextMonthStart;
    });
    const closeDurations = closedRows
      .map((row) => {
        const startedAt = row?.createdAt ? new Date(row.createdAt) : null;
        const closedAt = row?.updatedAt || row?.doneAt || row?.closedAt || row?.completedAt;
        const endedAt = closedAt ? new Date(closedAt) : null;
        if (!startedAt || !endedAt || Number.isNaN(startedAt.getTime()) || Number.isNaN(endedAt.getTime())) return null;
        return Math.max(0, (endedAt.getTime() - startedAt.getTime()) / 86400000);
      })
      .filter((value) => Number.isFinite(value));
    const averageDaysToClose = closeDurations.length
      ? Math.round(closeDurations.reduce((sum, value) => sum + value, 0) / closeDurations.length)
      : 0;
    const previewRows = [
      ...(Array.isArray(autoPreviewData?.firstTimeVisitors) ? autoPreviewData.firstTimeVisitors.map((row) => ({ rule: "First-time", ...row })) : []),
      ...(Array.isArray(autoPreviewData?.missedThreeWeeks) ? autoPreviewData.missedThreeWeeks.map((row) => ({ rule: "Missed 3 weeks", ...row })) : []),
      ...(Array.isArray(autoPreviewData?.atRiskPredicted) ? autoPreviewData.atRiskPredicted.map((row) => ({ rule: "At risk", ...row })) : []),
    ];
    const filterMode = commsActive ? "OPEN" : String(state.operationsFollowupFilter || "OPEN").toUpperCase();
    const filteredRows = filterMode === "CLOSED" ? closedRows : filterMode === "ALL" ? followups : openRows;
    const totalPages = Math.max(1, Math.ceil(filteredRows.length / visibleLimit));
    state.operationsFollowupPage = Math.min(Math.max(Number(state.operationsFollowupPage) || 1, 1), totalPages);
    const startIndex = (state.operationsFollowupPage - 1) * visibleLimit;
    const endIndex = startIndex + visibleLimit;
    const visibleRows = filteredRows.slice(startIndex, endIndex);

    if (el.operationsFollowupsOpen) el.operationsFollowupsOpen.textContent = formatCount(openRows.length);
    if (el.operationsFollowupsUrgent) el.operationsFollowupsUrgent.textContent = formatCount(overdueRows.length);
    if (el.operationsFollowupsMine) el.operationsFollowupsMine.textContent = formatCount(mineRows.length);
    if (el.operationsFollowupsClosedMonth) el.operationsFollowupsClosedMonth.textContent = formatCount(closedThisMonthRows.length);
    if (el.operationsFollowupsAvgCloseDays) el.operationsFollowupsAvgCloseDays.textContent = formatCount(averageDaysToClose);
    if (el.operationsFollowupsTableTitle) {
      el.operationsFollowupsTableTitle.textContent = commsActive
        ? "Member follow-ups"
        : filterMode === "CLOSED"
          ? "Closed care cases"
          : filterMode === "ALL"
            ? "All care cases"
            : "Open care cases";
    }
    if (el.operationsFollowupsCount) {
      el.operationsFollowupsCount.textContent =
        filterMode === "CLOSED"
          ? `${formatCount(closedRows.length)} closed`
          : filterMode === "ALL"
            ? `${formatCount(followups.length)} total`
            : `${formatCount(openRows.length)} open`;
    }
    if (el.operationsFollowupFilterStrip) {
      el.operationsFollowupFilterStrip.classList.toggle("hidden", commsActive);
    }
    if (el.operationsFollowupFilterOpenBtn) {
      el.operationsFollowupFilterOpenBtn.classList.toggle("is-active", filterMode === "OPEN");
    }
    if (el.operationsFollowupFilterClosedBtn) {
      el.operationsFollowupFilterClosedBtn.classList.toggle("is-active", filterMode === "CLOSED");
    }
    if (el.operationsFollowupFilterAllBtn) {
      el.operationsFollowupFilterAllBtn.classList.toggle("is-active", filterMode === "ALL");
    }
    if (el.operationsFollowupsVisibleMeta) {
      el.operationsFollowupsVisibleMeta.textContent = followupsData?.unavailable
        ? followupsData?.error || "Care queue visibility is unavailable right now."
        : !filteredRows.length
          ? filterMode === "CLOSED"
            ? "No closed care cases yet."
            : filterMode === "ALL"
              ? "No care cases yet."
              : "No active care cases are waiting right now."
          : filteredRows.length > visibleLimit
            ? `Showing page ${formatCount(state.operationsFollowupPage)} of ${formatCount(totalPages)}. Use the arrows to browse the rest of the ${filterMode === "CLOSED" ? "closed" : filterMode === "ALL" ? "care" : "open"} case list.`
            : filterMode === "CLOSED"
              ? `Showing all ${formatCount(closedRows.length)} closed care case(s).`
              : filterMode === "ALL"
                ? `Showing all ${formatCount(followups.length)} care case(s).`
                : `Showing all ${formatCount(openRows.length)} open care case(s).`;
    }
    if (el.operationsFollowupsPager) {
      el.operationsFollowupsPager.classList.toggle("hidden", followupsData?.unavailable || filteredRows.length <= visibleLimit);
    }
    if (el.operationsFollowupsPageLabel) {
      el.operationsFollowupsPageLabel.textContent = `Page ${formatCount(state.operationsFollowupPage)} of ${formatCount(totalPages)}`;
    }
    if (el.operationsFollowupsPrevBtn) {
      el.operationsFollowupsPrevBtn.disabled = state.operationsFollowupPage <= 1;
    }
    if (el.operationsFollowupsNextBtn) {
      el.operationsFollowupsNextBtn.disabled = state.operationsFollowupPage >= totalPages;
    }

    if (el.operationsFollowupsMeta) {
      el.operationsFollowupsMeta.textContent = followupsData?.unavailable
        ? followupsData?.error || "Follow-ups are unavailable right now."
        : !followups.length
          ? isCommunicationsTab()
            ? "The follow-up queue is clear right now."
            : "No care follow-up tasks are waiting right now."
          : isCommunicationsTab()
            ? `${formatCount(openRows.length)} open task(s), ${formatCount(overdueRows.length)} overdue, and ${formatCount(mineRows.length)} assigned to you.`
            : `${formatCount(openRows.length)} open care case(s), ${formatCount(overdueRows.length)} overdue, and ${formatCount(closedThisMonthRows.length)} closed this month. Open Comms for visitor follow-up execution.`;
    }

    if (el.operationsFollowupsBody) {
      if (!filteredRows.length) {
        state.operationsFollowupRows = [];
        state.operationsFollowupSelectedId = "";
        renderEmpty(
          el.operationsFollowupsBody,
          6,
          followupsData?.unavailable
            ? followupsData?.error || "Follow-ups are unavailable."
            : isCommunicationsTab()
            ? "No follow-up tasks waiting right now."
            : filterMode === "CLOSED"
              ? "No closed care cases right now."
              : filterMode === "ALL"
                ? "No care cases right now."
                : "No active care cases right now."
        );
        renderLastClosedFollowupDetail();
      } else {
        state.operationsFollowupRows = filteredRows.slice();
        const selectionStillValid = visibleRows.some((row) => String(row?.id || "") === String(state.operationsFollowupSelectedId || ""));
        if (!selectionStillValid) {
          if (state.operationsFollowupLastClosedRecord?.id) {
            state.operationsFollowupSelectedId = "";
          } else {
            state.operationsFollowupSelectedId = String(visibleRows[0]?.id || "");
          }
        }
        renderRowsWithFragment(
          el.operationsFollowupsBody,
          visibleRows.map((row) => {
            const tr = document.createElement("tr");
            const personName = row.personName || row.visitorName || row.memberId || "Member";
            const title = row.title || formatFollowupTypeLabel(row.followupType) || "Care case";
            const dueDate = row.dueAt ? formatDateOnly(row.dueAt) : formatDateOnly(row.createdAt);
            tr.dataset.followupId = String(row?.id || "");
            tr.tabIndex = 0;
            tr.setAttribute("aria-selected", String(row?.id || "") === String(state.operationsFollowupSelectedId || "") ? "true" : "false");
            tr.appendChild(createTableCell(personName));
            tr.appendChild(createTableCell(formatFollowupTypeLabel(row.followupType)));
            tr.appendChild(createTableCell(title));
            tr.appendChild(createTableCell(row.assignedMemberName || "Unassigned"));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(row.status), String(row.status || "OPEN")));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(dueDate));
            return tr;
          })
        );
        updateOperationsFollowupRowSelection();
        if (state.operationsFollowupSelectedId) {
          void syncOperationsFollowupDetail();
        } else {
          renderLastClosedFollowupDetail();
        }
      }
    }

    if (el.operationsQueueBody) {
      const openOverviewFollowup = (target) => {
        if (!(target instanceof Element)) return;
        const row = target.closest("tr[data-overview-followup-id]");
        if (!row) return;
        const followupId = String(row.getAttribute("data-overview-followup-id") || "").trim();
        if (!followupId) return;
        state.operationsFollowupLastClosedRecord = null;
        state.operationsFollowupPinnedRecord = null;
        state.operationsFollowupFilter = "OPEN";
        state.operationsFollowupPage = 1;
        state.operationsFollowupSelectedId = followupId;
        setOperationsView("followups");
      };

      el.operationsQueueBody.addEventListener("click", (event) => {
        openOverviewFollowup(event.target);
      });
      el.operationsQueueBody.addEventListener("keydown", (event) => {
        if (event.key !== "Enter" && event.key !== " ") return;
        event.preventDefault();
        openOverviewFollowup(event.target);
      });
    }

    renderOperationsFollowupMemberList(followupsData, openRows);

    if (el.operationsCareTimelineBody) {
      const timelineRows = followups
        .slice()
        .sort((left, right) =>
          String(right?.updatedAt || right?.doneAt || right?.closedAt || right?.completedAt || right?.createdAt || "").localeCompare(
            String(left?.updatedAt || left?.doneAt || left?.closedAt || left?.completedAt || left?.createdAt || "")
          )
        )
        .slice(0, 4);
      if (!timelineRows.length) {
        el.operationsCareTimelineBody.classList.add("empty-state");
        el.operationsCareTimelineBody.textContent = "Recent care activity will appear here.";
      } else {
        el.operationsCareTimelineBody.classList.remove("empty-state");
        const fragment = document.createDocumentFragment();
        timelineRows.forEach((row) => {
          const eventDate = row?.updatedAt || row?.doneAt || row?.closedAt || row?.completedAt || row?.createdAt;
          const note = truncateWorkspaceCopy(row?.notes || row?.details || "", 120);
          const dotTone = isDoneLikeStatus(row?.status)
            ? "gray"
            : overdueRows.some((item) => String(item?.id || "") === String(row?.id || ""))
              ? "warn"
              : "teal";
          const personName = row?.personName || row?.visitorName || row?.memberId || "Member";
          const title = row?.title || formatFollowupTypeLabel(row?.followupType) || "Care case";
          const detail = joinWorkspaceBits([
            row?.assignedMemberName || "Team",
            eventDate ? formatDateOnly(eventDate) : "",
            note || ""
          ]);

          const item = document.createElement("div");
          item.className = "operations-care-timeline-item";
          const dot = document.createElement("div");
          dot.className = `operations-care-timeline-dot operations-care-timeline-dot-${dotTone}`;
          const body = document.createElement("div");
          body.className = "operations-care-timeline-body";
          const heading = document.createElement("h4");
          const name = document.createElement("span");
          name.className = "operations-care-timeline-name";
          name.textContent = personName;
          const titleSpan = document.createElement("span");
          titleSpan.className = "operations-care-timeline-title";
          titleSpan.textContent = ` — ${title}`;
          heading.append(name, titleSpan);
          const para = document.createElement("p");
          para.textContent = detail || "No extra notes yet.";
          body.append(heading, para);
          item.append(dot, body);
          fragment.appendChild(item);
        });
        el.operationsCareTimelineBody.replaceChildren(fragment);
      }
    }

    if (el.operationsAutoFollowupsMeta) {
      if (autoPreviewData?.unavailable) {
        el.operationsAutoFollowupsMeta.textContent =
          autoPreviewData?.error || "Auto follow-up preview is unavailable right now.";
      } else {
        const meta = autoPreviewData?.meta || {};
        const visitorsActive = isCommunicationsTab() && String(state.communicationsEntry || "").trim().toLowerCase() === "visitors";
        el.operationsAutoFollowupsMeta.textContent = visitorsActive
          ? `${formatCount(previewRows.length)} visitor and care candidate(s) ready for review. Start here for first-time guests and people who need a next step.`
          : isCommunicationsTab()
            ? `${formatCount(previewRows.length)} visitor and care candidate(s) ready for review.`
            : `${formatCount(previewRows.length)} visitor and care candidate(s) previewed here. Open Comms to work the visitor queue.`;
      }
    }

    if (el.operationsAutoFollowupsBody) {
      if (!previewRows.length) {
        renderEmpty(
          el.operationsAutoFollowupsBody,
          4,
          autoPreviewData?.unavailable
            ? autoPreviewData?.error || "Auto follow-up preview is unavailable."
            : isCommunicationsTab()
              ? "No visitor or care suggestions waiting right now."
              : "No auto follow-up candidates right now."
        );
      } else {
        renderRowsWithFragment(
          el.operationsAutoFollowupsBody,
          previewRows.slice(0, 12).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.rule || "Rule"));
            tr.appendChild(createTableCell(row.fullName || row.memberId || "Member"));
            tr.appendChild(createTableCell(formatContactLine(row.phone, row.email) || "-"));
            tr.appendChild(createTableCell(formatDateOnly(row.firstServiceDate || row.lastServiceDate || row.predictedAt || row.scoredAt)));
            return tr;
          })
        );
      }
    }
  }

  function renderOperationsPrayer(prayerData) {
    const prayerRequests = Array.isArray(prayerData?.prayerRequests) ? prayerData.prayerRequests : [];
    const newRows = prayerRequests.filter((row) => String(row?.status || "").toUpperCase() === "NEW");
    const inProgressRows = prayerRequests.filter((row) => ["ASSIGNED", "IN_PROGRESS"].includes(String(row?.status || "").toUpperCase()));
    const mineRows = prayerRequests.filter((row) => String(row?.assignedToUserId || "") === String(state.profile?.id || ""));
    const closedRows = prayerRequests.filter((row) => String(row?.status || "").toUpperCase() === "CLOSED");

    if (el.operationsPrayerNew) el.operationsPrayerNew.textContent = formatCount(newRows.length);
    if (el.operationsPrayerInProgress) el.operationsPrayerInProgress.textContent = formatCount(inProgressRows.length);
    if (el.operationsPrayerMine) el.operationsPrayerMine.textContent = formatCount(mineRows.length);
    if (el.operationsPrayerClosed) el.operationsPrayerClosed.textContent = formatCount(closedRows.length);

    if (el.operationsPrayerMeta) {
      el.operationsPrayerMeta.textContent = prayerData?.unavailable
        ? prayerData?.error || "Prayer requests are unavailable right now."
        : `${formatCount(prayerRequests.length)} prayer request(s) loaded.`;
    }

    if (el.operationsPrayerFocusTitle || el.operationsPrayerFocusMeta || el.operationsPrayerFocusBadge || el.operationsPrayerFocusContext) {
      let title = "Review prayer requests that still need attention";
      let meta = "Use Prayer for the inbox, then move into Care when a request needs longer pastoral follow-up.";
      let context = `${formatCount(prayerRequests.length)} prayer request(s) loaded.`;
      let badgeLabel = "Prayer queue";
      let badgeClass = "pending";
      if (prayerData?.unavailable) {
        title = "Prayer requests are unavailable right now";
        meta = "Refresh this tab or return to Care while the prayer feed catches up.";
        context = prayerData?.error || "Prayer requests are unavailable.";
        badgeLabel = "Unavailable";
        badgeClass = "failed";
      } else if (newRows.length) {
        title = "New prayer requests still need a human touch";
        meta = "Start with the newest needs here, then move into Care when a prayer request becomes ongoing pastoral work.";
        context = `${formatCount(newRows.length)} new, ${formatCount(inProgressRows.length)} in progress, ${formatCount(mineRows.length)} assigned to you.`;
        badgeLabel = "Needs attention";
        badgeClass = "failed";
      } else if (inProgressRows.length) {
        title = "Follow through on in-progress prayer care";
        meta = "Keep active prayer work visible so the team finishes what has already started.";
        context = `${formatCount(inProgressRows.length)} in progress and ${formatCount(mineRows.length)} assigned to you.`;
        badgeLabel = "In progress";
        badgeClass = "pending";
      } else if (!prayerRequests.length) {
        title = "Prayer inbox is clear right now";
        meta = "No live prayer work is waiting. New requests will appear here when they come in.";
        context = "No prayer requests right now.";
        badgeLabel = "Clear";
        badgeClass = "paid";
      }
      if (el.operationsPrayerFocusTitle) el.operationsPrayerFocusTitle.textContent = title;
      if (el.operationsPrayerFocusMeta) el.operationsPrayerFocusMeta.textContent = meta;
      if (el.operationsPrayerFocusContext) el.operationsPrayerFocusContext.textContent = context;
      if (el.operationsPrayerFocusBadge) {
        el.operationsPrayerFocusBadge.className = `badge ${badgeClass}`;
        el.operationsPrayerFocusBadge.textContent = badgeLabel;
      }
    }

    if (el.operationsPrayerBody) {
      if (!prayerRequests.length) {
        renderEmpty(
          el.operationsPrayerBody,
          4,
          prayerData?.unavailable ? prayerData?.error || "Prayer requests are unavailable." : "No prayer requests right now."
        );
      } else {
        renderRowsWithFragment(
          el.operationsPrayerBody,
          prayerRequests.slice(0, 12).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.subject || row.memberName || "Prayer request"));
            tr.appendChild(createTableCell(row.memberName || row.memberId || "Member"));
            tr.appendChild(createTableCell(row.assignedToUserName || row.assignedTeam || "Unassigned"));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(row.status), String(row.status || "NEW")));
            tr.appendChild(statusTd);
            return tr;
          })
        );
      }
    }
  }

  function renderOperationsApologies(apologiesData) {
    const apologies = Array.isArray(apologiesData?.apologies) ? apologiesData.apologies : [];
    const todayIso = new Date().toISOString().slice(0, 10);
    const openRows = apologies.filter((row) => {
      const status = String(row?.status || "OPEN").trim().toUpperCase();
      return !["CLOSED", "DONE", "COMPLETED", "RESOLVED", "CANCELLED", "CANCELED"].includes(status);
    });
    const resolvedRows = apologies.filter((row) => {
      const status = String(row?.status || "").trim().toUpperCase();
      return ["CLOSED", "DONE", "COMPLETED", "RESOLVED"].includes(status);
    });
    const todayRows = apologies.filter((row) => String(row?.createdAt || "").slice(0, 10) === todayIso);

    if (el.operationsApologiesOpen) el.operationsApologiesOpen.textContent = formatCount(openRows.length);
    if (el.operationsApologiesToday) el.operationsApologiesToday.textContent = formatCount(todayRows.length);
    if (el.operationsApologiesResolved) el.operationsApologiesResolved.textContent = formatCount(resolvedRows.length);

    if (el.operationsApologiesMeta) {
      el.operationsApologiesMeta.textContent = apologiesData?.unavailable
        ? apologiesData?.error || "Apologies are unavailable right now."
        : `${formatCount(apologies.length)} apology record(s) loaded.`;
    }

    if (el.operationsApologiesBody) {
      if (!apologies.length) {
        renderEmpty(
          el.operationsApologiesBody,
          5,
          apologiesData?.unavailable ? apologiesData?.error || "Apologies are unavailable." : "No apologies have been submitted yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsApologiesBody,
          apologies.slice(0, 24).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.memberName || row.memberId || "Member"));
            tr.appendChild(createTableCell([row.serviceName, formatDateOnly(row.serviceDate)].filter(Boolean).join(" · ") || "-"));
            tr.appendChild(createTableCell(truncateWorkspaceCopy(row.reason || row.message || "Apology", 80)));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(row.status), String(row.status || "OPEN")));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(formatDateOnly(row.createdAt)));
            return tr;
          })
        );
      }
    }
  }

  function normalizeOperationsEventStatus(value) {
    const key = String(value || "DRAFT").trim().toUpperCase();
    if (key === "PUBLISHED") return "PUBLISHED";
    if (key === "CANCELLED" || key === "CANCELED") return "CANCELLED";
    return "DRAFT";
  }

  function mergeOperationsEventRows(listSets = []) {
    const merged = new Map();
    listSets.forEach((set) => {
      const rows = Array.isArray(set?.events) ? set.events : [];
      rows.forEach((row) => {
        const id = String(row?.id || "").trim();
        if (!id) return;
        merged.set(id, row);
      });
    });
    return Array.from(merged.values()).sort((left, right) => {
      const leftEnds = String(left?.endsAt || left?.startsAt || "");
      const rightEnds = String(right?.endsAt || right?.startsAt || "");
      const leftUpcoming = leftEnds >= isoTodayLocal();
      const rightUpcoming = rightEnds >= isoTodayLocal();
      if (leftUpcoming !== rightUpcoming) return leftUpcoming ? -1 : 1;
      if (leftUpcoming) {
        return String(left?.startsAt || "").localeCompare(String(right?.startsAt || ""));
      }
      return String(right?.startsAt || "").localeCompare(String(left?.startsAt || ""));
    });
  }

  function formatOperationsEventTarget(value) {
    const numericValue = Number(value);
    if (!Number.isFinite(numericValue) || numericValue <= 0) return "No limit";
    return formatCount(numericValue);
  }

  function formatFileSize(bytes) {
    const numeric = Number(bytes);
    if (!Number.isFinite(numeric) || numeric <= 0) return "0 B";
    if (numeric >= 1024 * 1024) return `${(numeric / (1024 * 1024)).toFixed(1)} MB`;
    if (numeric >= 1024) return `${Math.round(numeric / 1024)} KB`;
    return `${Math.round(numeric)} B`;
  }

  function buildOperationsPublicEventRegistrationUrl(row = {}) {
    const explicit = String(row?.publicRegistrationUrl || "").trim();
    if (explicit) return explicit;
    const eventId = String(row?.id || state.operationsEventEditor?.eventId || "").trim();
    if (!UUID_REGEX.test(eventId)) return "";
    return `${window.location.origin}/event-register.html?eventId=${encodeURIComponent(eventId)}`;
  }

  function setOperationsEventEditorState(next = {}) {
    state.operationsEventEditor = Object.assign(createInitialOperationsEventEditorState(), state.operationsEventEditor || {}, next || {});
  }

  function renderOperationsEventPosterPreview() {
    if (!el.operationsEventPosterPreview || !el.operationsEventPosterHelp) return;
    const posterUrl = String(el.operationsEventPosterUrlInput?.value || "").trim();
    const editorState = state.operationsEventEditor || createInitialOperationsEventEditorState();
    const previewSrc = posterUrl || String(editorState.posterDataUrl || "").trim();

    if (editorState.posterWarning) {
      el.operationsEventPosterHelp.textContent = editorState.posterWarning;
    } else if (editorState.posterUploadName) {
      el.operationsEventPosterHelp.textContent = `${editorState.posterUploadName} is ready for this event.`;
    } else if (posterUrl) {
      el.operationsEventPosterHelp.textContent = "Hosted poster URL will be used for this event.";
    } else {
      el.operationsEventPosterHelp.textContent = "No poster uploaded yet.";
    }

    if (!previewSrc) {
      el.operationsEventPosterPreview.className = "operations-event-poster-preview empty-state";
      el.operationsEventPosterPreview.textContent = "No poster uploaded yet.";
      return;
    }

    el.operationsEventPosterPreview.className = "operations-event-poster-preview";
    const img = document.createElement("img");
    img.src = previewSrc;
    img.alt = "Event poster preview";
    el.operationsEventPosterPreview.replaceChildren(img);
  }

  function renderOperationsEventShareUi() {
    const editorState = state.operationsEventEditor || createInitialOperationsEventEditorState();
    const shareUrl = buildOperationsPublicEventRegistrationUrl(editorState);
    const published = normalizeOperationsEventStatus(editorState.status) === "PUBLISHED" && !!shareUrl;
    const ticketed = editorState.isTicketed === true;

    if (el.operationsEventShareBtn) el.operationsEventShareBtn.disabled = !published;
    if (el.operationsEventCopyLinkBtn) el.operationsEventCopyLinkBtn.disabled = !published;
    if (el.operationsEventOpenPublicLink) {
      el.operationsEventOpenPublicLink.classList.toggle("hidden", !published);
      el.operationsEventOpenPublicLink.href = published ? shareUrl : "#";
    }

    if (el.operationsEventShareMeta) {
      if (!editorState.eventId) {
        el.operationsEventShareMeta.textContent =
          "Save the event first. Published events expose a public registration and ticket link for external guests.";
      } else if (!published) {
        el.operationsEventShareMeta.textContent =
          "Publish this event to unlock the public registration and ticket link for external guests.";
      } else if (ticketed) {
        el.operationsEventShareMeta.textContent =
          "External guests can use this public link to register and buy tickets without using the app.";
      } else {
        el.operationsEventShareMeta.textContent =
          "External guests can use this public link to register for the event without using the app.";
      }
    }
  }

  function syncOperationsEventSubmitUi() {
    const editorState = state.operationsEventEditor || createInitialOperationsEventEditorState();
    const editing = !!String(el.operationsEventIdInput?.value || "").trim();
    if (el.operationsEventSubmitBtn) {
      el.operationsEventSubmitBtn.textContent = editing ? "Update event" : "Create event";
    }
    if (el.operationsEventDialogLabel) {
      el.operationsEventDialogLabel.textContent = editing ? "Edit church event" : "Create church event";
    }
    if (el.operationsEventDialogTitle) {
      el.operationsEventDialogTitle.textContent =
        editing ? String(editorState.title || el.operationsEventTitleInput?.value || "Church event").trim() || "Church event" : "New church event";
    }
    if (el.operationsEventDialogMeta) {
      el.operationsEventDialogMeta.textContent = editing
        ? "Update the event, poster, and public sharing here."
        : "Create the event here, then publish it to open public registration and ticket sharing.";
    }
    renderOperationsEventPosterPreview();
    renderOperationsEventShareUi();
  }

  function resetOperationsEventForm() {
    if (el.operationsEventForm) el.operationsEventForm.reset();
    if (el.operationsEventIdInput) el.operationsEventIdInput.value = "";
    if (el.operationsEventStatusSelect) el.operationsEventStatusSelect.value = "DRAFT";
    if (el.operationsEventNotifyOnPublishInput) el.operationsEventNotifyOnPublishInput.checked = true;
    if (el.operationsEventPosterFileInput) el.operationsEventPosterFileInput.value = "";
    state.operationsEventEditor = createInitialOperationsEventEditorState();
    syncOperationsEventSubmitUi();
  }

  function fillOperationsEventForm(row = {}) {
    if (el.operationsEventIdInput) el.operationsEventIdInput.value = String(row?.id || "").trim();
    if (el.operationsEventTitleInput) el.operationsEventTitleInput.value = String(row?.title || "").trim();
    if (el.operationsEventDateInput) el.operationsEventDateInput.value = toDateInputValue(row?.startsAt);
    if (el.operationsEventStartsAtInput) el.operationsEventStartsAtInput.value = toTimeInputValue(row?.startsAt);
    if (el.operationsEventEndsAtInput) el.operationsEventEndsAtInput.value = toTimeInputValue(row?.endsAt);
    if (el.operationsEventVenueInput) el.operationsEventVenueInput.value = String(row?.venue || "").trim();
    if (el.operationsEventPosterUrlInput) el.operationsEventPosterUrlInput.value = String(row?.posterUrl || "").trim();
    if (el.operationsEventPosterFileInput) el.operationsEventPosterFileInput.value = "";
    if (el.operationsEventStatusSelect) el.operationsEventStatusSelect.value = normalizeOperationsEventStatus(row?.status);
    if (el.operationsEventCapacityInput) el.operationsEventCapacityInput.value = row?.capacity == null ? "" : String(row.capacity);
    if (el.operationsEventPriceInput) el.operationsEventPriceInput.value = row?.price == null ? "" : String(row.price);
    if (el.operationsEventIsTicketedInput) el.operationsEventIsTicketedInput.checked = row?.isTicketed === true;
    if (el.operationsEventNotifyOnPublishInput) el.operationsEventNotifyOnPublishInput.checked = row?.notifyOnPublish !== false;
    if (el.operationsEventDescriptionInput) el.operationsEventDescriptionInput.value = String(row?.description || "").trim();
    setOperationsEventEditorState({
      eventId: String(row?.id || "").trim(),
      title: String(row?.title || "").trim(),
      status: normalizeOperationsEventStatus(row?.status),
      isTicketed: row?.isTicketed === true,
      publicRegistrationUrl: buildOperationsPublicEventRegistrationUrl(row),
      posterDataUrl: String(row?.posterDataUrl || "").trim(),
      posterUploadName: "",
      posterWarning: row?.posterDataTooLarge
        ? "The saved poster is too large to preview here. Use a poster URL or replace it with a smaller image."
        : "",
      posterTooLarge: row?.posterDataTooLarge === true,
    });
    syncOperationsEventSubmitUi();
  }

  function readOperationsEventFormValues() {
    const id = String(el.operationsEventIdInput?.value || "").trim();
    const title = String(el.operationsEventTitleInput?.value || "").trim();
    const dateValue = String(el.operationsEventDateInput?.value || "").trim();
    const startsAtValue = String(el.operationsEventStartsAtInput?.value || "").trim();
    const endsAtValue = String(el.operationsEventEndsAtInput?.value || "").trim();
    const venue = String(el.operationsEventVenueInput?.value || "").trim();
    const posterUrl = String(el.operationsEventPosterUrlInput?.value || "").trim();
    const status = normalizeOperationsEventStatus(el.operationsEventStatusSelect?.value || "DRAFT");
    const isTicketed = el.operationsEventIsTicketedInput?.checked === true;
    const notifyOnPublish = el.operationsEventNotifyOnPublishInput?.checked !== false;
    const description = String(el.operationsEventDescriptionInput?.value || "").trim();
    const capacityValue = String(el.operationsEventCapacityInput?.value || "").trim();
    const priceValue = String(el.operationsEventPriceInput?.value || "").trim();
    const posterDataUrl = String(state.operationsEventEditor?.posterDataUrl || "").trim();

    if (!title) throw new Error("Title is required.");
    if (!dateValue) throw new Error("Event date is required.");
    if (!startsAtValue) throw new Error("Start time is required.");

    const startsAt = buildIsoDateTime(dateValue, startsAtValue);
    const endsAt = endsAtValue ? buildIsoDateTime(dateValue, endsAtValue) : null;
    if (!startsAt) throw new Error("Start time is required.");
    if (endsAt && new Date(endsAt).getTime() < new Date(startsAt).getTime()) {
      throw new Error("End time must be after the start time.");
    }

    const capacity =
      capacityValue === ""
        ? null
        : Number.isInteger(Number(capacityValue)) && Number(capacityValue) > 0
          ? Number(capacityValue)
          : NaN;
    if (Number.isNaN(capacity)) {
      throw new Error("Ticket target must be a whole number greater than zero.");
    }

    const price =
      priceValue === ""
        ? null
        : Number.isFinite(Number(priceValue)) && Number(priceValue) >= 0
          ? Number(priceValue)
          : NaN;
    if (Number.isNaN(price)) {
      throw new Error("Ticket price must be zero or greater.");
    }
    if (isTicketed && !(Number.isFinite(price) && Number(price) > 0)) {
      throw new Error("Ticketed events need a price greater than zero.");
    }

    return {
      id,
      payload: {
        title,
        description: description || null,
        startsAt,
        endsAt: endsAt || null,
        venue: venue || null,
        posterUrl: posterUrl || null,
        posterDataUrl: posterDataUrl || null,
        capacity,
        isTicketed,
        price: isTicketed ? price : null,
        status,
        notifyOnPublish,
      },
    };
  }

  async function loadImageElementFromFile(file) {
    return new Promise((resolve, reject) => {
      const objectUrl = URL.createObjectURL(file);
      const image = new Image();
      image.onload = () => {
        URL.revokeObjectURL(objectUrl);
        resolve(image);
      };
      image.onerror = () => {
        URL.revokeObjectURL(objectUrl);
        reject(new Error("Could not read the poster image."));
      };
      image.src = objectUrl;
    });
  }

  async function compressOperationsEventPosterFile(file) {
    if (!(file instanceof File)) throw new Error("Choose an image file first.");
    if (file.size > EVENT_POSTER_SOURCE_MAX_BYTES) {
      throw new Error("Poster image must be 20MB or smaller.");
    }

    const image = await loadImageElementFromFile(file);
    const canvas = document.createElement("canvas");
    const context = canvas.getContext("2d");
    if (!context) {
      throw new Error("This browser cannot prepare the poster image.");
    }

    const strategies = [
      { maxWidth: 1600, quality: 0.92 },
      { maxWidth: 1400, quality: 0.88 },
      { maxWidth: 1240, quality: 0.84 },
      { maxWidth: 1080, quality: 0.8 },
      { maxWidth: 960, quality: 0.76 },
      { maxWidth: 840, quality: 0.72 },
      { maxWidth: 720, quality: 0.68 },
    ];

    const naturalWidth = Math.max(1, Number(image.naturalWidth || image.width || 1));
    const naturalHeight = Math.max(1, Number(image.naturalHeight || image.height || 1));

    for (const strategy of strategies) {
      const scale = Math.min(1, strategy.maxWidth / naturalWidth);
      canvas.width = Math.max(1, Math.round(naturalWidth * scale));
      canvas.height = Math.max(1, Math.round(naturalHeight * scale));
      context.clearRect(0, 0, canvas.width, canvas.height);
      context.drawImage(image, 0, 0, canvas.width, canvas.height);
      const dataUrl = canvas.toDataURL("image/jpeg", strategy.quality);
      if (dataUrl.length <= EVENT_POSTER_DATA_URL_MAX_LENGTH) {
        return dataUrl;
      }
    }

    throw new Error("This poster is too large to upload here. Use a poster URL or a smaller image.");
  }

  function clearOperationsEventPosterUpload({ keepMessage = false } = {}) {
    setOperationsEventEditorState({
      posterDataUrl: "",
      posterUploadName: "",
      posterTooLarge: false,
      posterWarning: keepMessage ? state.operationsEventEditor?.posterWarning || "" : "",
    });
    if (el.operationsEventPosterFileInput) el.operationsEventPosterFileInput.value = "";
    syncOperationsEventSubmitUi();
  }

  async function handleOperationsEventPosterFileChange() {
    const file = el.operationsEventPosterFileInput?.files?.[0];
    if (!(file instanceof File)) return;

    setOperationsEventEditorState({
      posterWarning: `Preparing ${file.name} (${formatFileSize(file.size)})...`,
    });
    syncOperationsEventSubmitUi();

    try {
      const dataUrl = await compressOperationsEventPosterFile(file);
      if (el.operationsEventPosterUrlInput) el.operationsEventPosterUrlInput.value = "";
      setOperationsEventEditorState({
        posterDataUrl: dataUrl,
        posterUploadName: file.name,
        posterTooLarge: false,
        posterWarning: `Uploaded ${file.name}. ChurPay optimized it for this event.`,
      });
      toast("Poster image ready.", "success");
    } catch (err) {
      setOperationsEventEditorState({
        posterDataUrl: "",
        posterUploadName: file.name,
        posterTooLarge: true,
        posterWarning: err?.message || "Could not prepare the poster image.",
      });
      toast(err?.message || "Could not prepare the poster image.", "error");
    } finally {
      if (el.operationsEventPosterFileInput) el.operationsEventPosterFileInput.value = "";
      syncOperationsEventSubmitUi();
    }
  }

  async function shareOperationsEventPublicLink(row = {}, { copyOnly = false } = {}) {
    const safeRow = Object.assign({}, row || {}, {
      id: String(row?.id || state.operationsEventEditor?.eventId || "").trim(),
      status: normalizeOperationsEventStatus(row?.status || state.operationsEventEditor?.status || "DRAFT"),
      isTicketed: row?.isTicketed != null ? row.isTicketed === true : state.operationsEventEditor?.isTicketed === true,
      title: String(row?.title || state.operationsEventEditor?.title || "").trim(),
      publicRegistrationUrl: buildOperationsPublicEventRegistrationUrl(row),
    });

    if (safeRow.status !== "PUBLISHED") {
      toast("Publish the event first to unlock the public registration link.", "error");
      return;
    }
    const link = buildOperationsPublicEventRegistrationUrl(safeRow);
    if (!link) {
      toast("Save the event first to generate the public link.", "error");
      return;
    }

    const shareTitle = safeRow.title || "Church event";
    if (!copyOnly && navigator.share) {
      try {
        await navigator.share({ title: shareTitle, url: link });
        return;
      } catch (_err) {
        // Fall back to clipboard below.
      }
    }

    await copyToClipboard(link, safeRow.isTicketed ? "Ticket link copied for sharing." : "Event link copied for sharing.");
  }

  function openOperationsEventCreateDialog() {
    resetOperationsEventForm();
    openOperationsEventDialog();
    window.setTimeout(() => el.operationsEventTitleInput?.focus(), 20);
  }

  function openOperationsEventEditDialog(row = {}) {
    fillOperationsEventForm(row);
    openOperationsEventDialog();
    window.setTimeout(() => el.operationsEventTitleInput?.focus(), 20);
  }

  function renderOperationsEvents(eventsData) {
    const rows = Array.isArray(eventsData?.events) ? eventsData.events : [];
    state.operationsEventRows = rows;
    const publishedRows = rows.filter((row) => normalizeOperationsEventStatus(row?.status) === "PUBLISHED");
    const draftRows = rows.filter((row) => normalizeOperationsEventStatus(row?.status) === "DRAFT");
    const ticketedRows = rows.filter((row) => row?.isTicketed === true);
    const todayIso = isoTodayLocal();
    const liveDeskRows = rows.filter((row) => {
      if (normalizeOperationsEventStatus(row?.status) !== "PUBLISHED") return false;
      return String(row?.endsAt || row?.startsAt || "") >= todayIso;
    });

    if (el.operationsEventsDraftTotal) el.operationsEventsDraftTotal.textContent = formatCount(draftRows.length);
    if (el.operationsEventsPublishedTotal) el.operationsEventsPublishedTotal.textContent = formatCount(publishedRows.length);
    if (el.operationsEventsTicketedTotal) el.operationsEventsTicketedTotal.textContent = formatCount(ticketedRows.length);
    if (el.operationsEventsDeskReadyTotal) el.operationsEventsDeskReadyTotal.textContent = formatCount(liveDeskRows.length);

    if (el.operationsEventsMeta) {
      if (eventsData?.unavailable) {
        el.operationsEventsMeta.textContent = eventsData?.error || "Church events are unavailable right now.";
      } else if (!rows.length) {
        el.operationsEventsMeta.textContent =
          "Create, update, and review church events, posters, and public links from one place.";
      } else {
        el.operationsEventsMeta.textContent = `${formatCount(rows.length)} event(s) loaded. ${formatCount(
          publishedRows.length
        )} published, ${formatCount(draftRows.length)} draft, ${formatCount(
          liveDeskRows.length
        )} ready for the event desk.`;
      }
    }

    if (el.operationsEventsFocusTitle || el.operationsEventsFocusMeta || el.operationsEventsFocusBadge || el.operationsEventsFocusContext) {
      let title = "Create or publish the next event";
      let meta = "Keep posters, public registration, tickets, and the event desk tied to the same event record.";
      let context = "No event summary yet.";
      let badgeLabel = "Events ready";
      let badgeClass = "pending";
      if (eventsData?.unavailable) {
        title = "Church events are unavailable right now";
        meta = "Refresh this tab before working the next event.";
        context = eventsData?.error || "Church events are unavailable.";
        badgeLabel = "Unavailable";
        badgeClass = "failed";
      } else if (liveDeskRows.length) {
        title = "Open the event desk for live arrivals";
        meta = "Published events that are still active should move straight into the event desk for guest arrival and ticket scans.";
        context = `${formatCount(liveDeskRows.length)} published event(s) are ready for the event desk right now.`;
        badgeLabel = "Desk ready";
        badgeClass = "paid";
      } else if (draftRows.length) {
        title = "Publish the next event and unlock sharing";
        meta = "Use the event form to finish the poster, ticket settings, and public link before the team starts promoting it.";
        context = `${formatCount(draftRows.length)} draft event(s) are waiting to be published.`;
        badgeLabel = "Drafts waiting";
        badgeClass = "pending";
      } else if (publishedRows.length) {
        title = "Monitor published events and registrations";
        meta = "Use this workspace to keep public registration, tickets, and event-day arrivals connected.";
        context = `${formatCount(publishedRows.length)} published event(s) and ${formatCount(ticketedRows.length)} ticketed event(s) loaded.`;
        badgeLabel = "Published";
        badgeClass = "paid";
      } else if (!rows.length) {
        title = "Create the next church event";
        meta = "Start with the full event form, then publish the event to open public registration and ticket sharing.";
        context = "No events created yet.";
        badgeLabel = "Start here";
        badgeClass = "pending";
      }
      if (el.operationsEventsFocusTitle) el.operationsEventsFocusTitle.textContent = title;
      if (el.operationsEventsFocusMeta) el.operationsEventsFocusMeta.textContent = meta;
      if (el.operationsEventsFocusContext) el.operationsEventsFocusContext.textContent = context;
      if (el.operationsEventsFocusBadge) {
        el.operationsEventsFocusBadge.className = `badge ${badgeClass}`;
        el.operationsEventsFocusBadge.textContent = badgeLabel;
      }
    }
    if (el.operationsEventsDeskBtn) {
      const canOpenDesk = !eventsData?.unavailable && liveDeskRows.length > 0;
      el.operationsEventsDeskBtn.disabled = !canOpenDesk;
      el.operationsEventsDeskBtn.setAttribute("aria-disabled", canOpenDesk ? "false" : "true");
    }

    if (el.operationsEventsBody) {
      if (!rows.length) {
        renderEmpty(
          el.operationsEventsBody,
          6,
          eventsData?.unavailable ? eventsData?.error || "Church events are unavailable." : "No events created yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsEventsBody,
          rows.slice(0, 20).map((row) => {
            const tr = document.createElement("tr");
            const rowStatus = normalizeOperationsEventStatus(row?.status);
            const deskEligible = rowStatus === "PUBLISHED" && String(row?.endsAt || row?.startsAt || "") >= todayIso;
            const shareEligible = rowStatus === "PUBLISHED" && !!buildOperationsPublicEventRegistrationUrl(row);
            const titleTd = document.createElement("td");
            titleTd.append(document.createTextNode(row?.title || "Event"));
            const note = document.createElement("div");
            note.className = "table-note";
            note.textContent = row?.campusName || row?.campusCode || "Main / Unassigned";
            titleTd.appendChild(note);
            tr.appendChild(titleTd);
            tr.appendChild(createTableCell(formatDate(row?.startsAt || row?.createdAt)));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(rowStatus), rowStatus));
            tr.appendChild(statusTd);
            const soldTd = document.createElement("td");
            soldTd.append(document.createTextNode(`${formatCount(row?.ticketsSoldCount || 0)} sold`));
            const soldNote = document.createElement("div");
            soldNote.className = "table-note";
            soldNote.textContent = `${formatCount(row?.totalRegistrationCount || row?.totalRegistrationsCount || 0)} registrations | ${formatCount(
              row?.externalRegistrationsCount || 0
            )} external | target ${formatOperationsEventTarget(row?.capacity)}`;
            soldTd.appendChild(soldNote);
            tr.appendChild(soldTd);
            tr.appendChild(createTableCell(row?.venue || "-"));
            const actionsTd = document.createElement("td");
            actionsTd.className = "member-actions-cell";
            const actions = document.createElement("div");
            actions.className = "actions-cell";
            const editBtn = document.createElement("button");
            editBtn.className = "btn ghost";
            editBtn.type = "button";
            editBtn.dataset.eventAction = "edit";
            editBtn.dataset.id = String(row?.id || "");
            editBtn.textContent = "Edit";
            actions.appendChild(editBtn);
            if (shareEligible) {
              const shareBtn = document.createElement("button");
              shareBtn.className = "btn ghost";
              shareBtn.type = "button";
              shareBtn.dataset.eventAction = "share";
              shareBtn.dataset.id = String(row?.id || "");
              shareBtn.textContent = "Share link";
              actions.appendChild(shareBtn);
            }
            if (deskEligible) {
              const deskBtn = document.createElement("button");
              deskBtn.className = "btn ghost";
              deskBtn.type = "button";
              deskBtn.dataset.eventAction = "desk";
              deskBtn.dataset.id = String(row?.id || "");
              deskBtn.textContent = "Open event desk";
              actions.appendChild(deskBtn);
            }
            actionsTd.appendChild(actions);
            tr.appendChild(actionsTd);
            return tr;
          })
        );
      }
    }

    const editingId = String(el.operationsEventIdInput?.value || "").trim();
    if (editingId) {
      const editingRow = rows.find((row) => String(row?.id || "").trim() === editingId) || null;
      if (editingRow) {
        fillOperationsEventForm(editingRow);
      } else {
        resetOperationsEventForm();
      }
      return;
    }
    syncOperationsEventSubmitUi();
  }

  async function loadOperationsEvents() {
    const statuses = ["PUBLISHED", "DRAFT", "CANCELLED"];
    const responses = await Promise.all(
      statuses.map((status) =>
        safeWorkspaceRequest(
          () =>
            apiRequest(
              "/api/admin/church-life/events" +
                buildQuery({ status, timeScope: "ALL", limit: 40 })
            ),
          { events: [], meta: { status, timeScope: "ALL", limit: 40 } }
        )
      )
    );
    const unavailable = responses.every((response) => response?.unavailable);
    const error = unavailable ? String(responses.find((response) => response?.error)?.error || "").trim() : "";
    const events = mergeOperationsEventRows(responses);
    const data = { unavailable, error, events };
    renderOperationsEvents(data);
    return data;
  }

  async function submitOperationsEvent(event) {
    event.preventDefault();
    const { id, payload } = readOperationsEventFormValues();
    const submitter = event.submitter || el.operationsEventSubmitBtn || null;
    setBusy(submitter, true, id ? "Saving..." : "Creating...", id ? "Update event" : "Create event");
    try {
      const data = await apiRequest(
        id ? `/api/admin/church-life/events/${encodeURIComponent(id)}` : "/api/admin/church-life/events",
        {
          method: id ? "PATCH" : "POST",
          body: payload,
        }
      );
      const savedEvent = data?.event || null;
      if (savedEvent) fillOperationsEventForm(savedEvent);
      else syncOperationsEventSubmitUi();
      toast(id ? "Event updated." : "Event created.", "success");
      await loadOperationsEvents();
    } finally {
      setBusy(submitter, false, id ? "Saving..." : "Creating...", id ? "Update event" : "Create event");
    }
  }

  function renderOperationsBroadcasts(broadcastsData, audiencesData, templatesData) {
    const broadcasts = Array.isArray(broadcastsData?.broadcasts) ? broadcastsData.broadcasts : [];
    const audiences = Array.isArray(audiencesData?.audiences) ? audiencesData.audiences : [];
    const templates = Array.isArray(templatesData?.templates) ? templatesData.templates : [];
    state.operationsBroadcastRows = broadcasts;
    state.operationsBroadcastAudienceRows = audiences;
    state.operationsBroadcastTemplateRows = templates;
    const totalAudience = broadcasts.reduce((sum, row) => sum + Number(row?.audienceCount || 0), 0);
    const totalSent = broadcasts.reduce((sum, row) => sum + Number(row?.sentCount || 0), 0);
    const totalFailed = broadcasts.reduce((sum, row) => sum + Number(row?.failedCount || 0), 0);
    const automatedCount = broadcasts.filter((row) => !String(row?.createdByName || "").trim()).length;

    if (el.operationsBroadcastsTotal) el.operationsBroadcastsTotal.textContent = formatCount(broadcasts.length);
    if (el.operationsBroadcastsAudience) el.operationsBroadcastsAudience.textContent = formatCount(totalAudience);
    if (el.operationsBroadcastsSent) el.operationsBroadcastsSent.textContent = formatCount(totalSent);
    if (el.operationsBroadcastsFailed) el.operationsBroadcastsFailed.textContent = formatCount(totalFailed);

    if (el.operationsBroadcastsMeta) {
      el.operationsBroadcastsMeta.textContent = broadcastsData?.unavailable
        ? broadcastsData?.error || "Broadcasts are unavailable right now."
        : isCommunicationsTab()
          ? `${formatCount(broadcasts.length)} recent broadcast(s), ${formatCount(automatedCount)} automated, plus messaging audiences and templates.`
          : `${formatCount(broadcasts.length)} recent broadcast(s) loaded.`;
    }

    if (el.operationsBroadcastsBody) {
      if (!broadcasts.length) {
        renderEmpty(
          el.operationsBroadcastsBody,
          4,
          broadcastsData?.unavailable
            ? broadcastsData?.error || "Broadcasts are unavailable."
            : isCommunicationsTab()
              ? "No broadcast messages sent yet."
              : "No broadcast history yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsBroadcastsBody,
          broadcasts.slice(0, 12).map((row) => {
            const tr = document.createElement("tr");
            const titleTd = createTableCell("");
            const titleWrap = document.createElement("div");
            titleWrap.style.display = "grid";
            titleWrap.style.gap = "4px";

            const titleLine = document.createElement("div");
            titleLine.textContent = row.title || "Broadcast";
            titleLine.style.fontWeight = "700";
            titleLine.style.color = "var(--admin-ink, #0f172a)";
            titleWrap.appendChild(titleLine);

            const metaLine = document.createElement("div");
            const mode = row?.createdByName ? `Sent by ${row.createdByName}` : "Automated";
            const segment = `${labelizeToken(row?.segmentKey, "All members")}${row?.segmentTag ? `: ${row.segmentTag}` : ""}`;
            metaLine.textContent = `${mode} · ${segment}`;
            metaLine.style.fontSize = "12px";
            metaLine.style.color = "var(--admin-text-soft, rgba(15,23,42,0.65))";
            titleWrap.appendChild(metaLine);

            const bodyLine = document.createElement("div");
            const bodyText = String(row?.body || "").trim();
            const autoCampaignKey = String(row?.dataJson?.autoCampaignKey || "").trim();
            bodyLine.textContent = autoCampaignKey
              ? `Auto campaign: ${labelizeToken(autoCampaignKey, autoCampaignKey)}`
              : bodyText
                ? bodyText.length > 88
                  ? `${bodyText.slice(0, 88)}…`
                  : bodyText
                : "No message preview";
            bodyLine.style.fontSize = "12px";
            bodyLine.style.color = "var(--admin-text-soft, rgba(15,23,42,0.65))";
            titleWrap.appendChild(bodyLine);

            titleTd.textContent = "";
            titleTd.appendChild(titleWrap);
            tr.appendChild(titleTd);
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(row.status), String(row.status || "DRAFT")));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(formatCount(row.audienceCount || 0)));
            tr.appendChild(createTableCell(formatDate(row.sentAt || row.createdAt)));
            return tr;
          })
        );
      }
    }

    if (el.operationsBroadcastAudiencesBody) {
      if (!audiences.length) {
        renderEmpty(
          el.operationsBroadcastAudiencesBody,
          3,
          audiencesData?.unavailable
            ? audiencesData?.error || "Saved audiences are unavailable."
            : "No saved audiences yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsBroadcastAudiencesBody,
          audiences.slice(0, 8).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.name || "Audience"));
            tr.appendChild(createTableCell(`${labelizeToken(row.segmentKey, "All members")}${row.segmentTag ? `: ${row.segmentTag}` : ""}`));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(row.active === false ? "failed" : "paid", row.active === false ? "Inactive" : "Active"));
            tr.appendChild(statusTd);
            return tr;
          })
        );
      }
    }

    if (el.operationsBroadcastTemplatesBody) {
      if (!templates.length) {
        renderEmpty(
          el.operationsBroadcastTemplatesBody,
          3,
          templatesData?.unavailable
            ? templatesData?.error || "Templates are unavailable."
            : "No broadcast templates yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsBroadcastTemplatesBody,
          templates.slice(0, 8).map((row) => {
            const tr = document.createElement("tr");
            const nameTd = createTableCell("");
            const nameWrap = document.createElement("div");
            nameWrap.style.display = "grid";
            nameWrap.style.gap = "4px";

            const nameLine = document.createElement("div");
            nameLine.textContent = row.name || row.title || "Template";
            nameLine.style.fontWeight = "700";
            nameLine.style.color = "var(--admin-ink, #0f172a)";
            nameWrap.appendChild(nameLine);

            const titleLine = document.createElement("div");
            titleLine.textContent = row.title || "No default title";
            titleLine.style.fontSize = "12px";
            titleLine.style.color = "var(--admin-text-soft, rgba(15,23,42,0.65))";
            nameWrap.appendChild(titleLine);

            nameTd.appendChild(nameWrap);
            tr.appendChild(nameTd);
            tr.appendChild(createTableCell(`${labelizeToken(row.defaultSegmentKey, "All members")}${row.defaultSegmentTag ? `: ${row.defaultSegmentTag}` : ""}`));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(row.active === false ? "failed" : "paid", row.active === false ? "Inactive" : "Active"));
            tr.appendChild(statusTd);
            return tr;
          })
        );
      }
    }
  }

  function renderOperationsVolunteers(volunteerData, schedulesData, ministriesData, rolesData, reviewsData, auditData) {
    const summary = volunteerData?.summary || {};
    const overloadMembers = Array.isArray(volunteerData?.overloadMembers) ? volunteerData.overloadMembers : [];
    const schedules = Array.isArray(schedulesData?.schedules) ? schedulesData.schedules : [];
    const ministries = Array.isArray(ministriesData?.ministries) ? ministriesData.ministries : [];
    const roles = Array.isArray(rolesData?.ministryRoles) ? rolesData.ministryRoles : [];
    const reviews = Array.isArray(reviewsData?.volunteerTerms) ? reviewsData.volunteerTerms : [];
    const auditLogs = Array.isArray(auditData?.logs) ? auditData.logs : [];
    const todayIso = isoTodayLocal();
    const todayRows = schedules.filter((row) => String(row?.scheduleDate || "") === todayIso);

    if (el.operationsVolunteersOpenTerms) el.operationsVolunteersOpenTerms.textContent = formatCount(summary.openTerms || 0);
    if (el.operationsVolunteersReviewsDue) el.operationsVolunteersReviewsDue.textContent = formatCount(summary.reviewsDue || 0);
    if (el.operationsVolunteersHighLoad) el.operationsVolunteersHighLoad.textContent = formatCount(summary.highLoadMembers || 0);
    if (el.operationsVolunteersOverload) el.operationsVolunteersOverload.textContent = formatCount(summary.overloadMembers || 0);

    if (el.operationsVolunteersMeta) {
      const parts = [];
      if (volunteerData?.unavailable) parts.push(volunteerData?.error || "Volunteer insights are unavailable right now.");
      else parts.push(`${formatCount(overloadMembers.length)} overload alert(s) loaded.`);
      if (schedulesData?.unavailable) parts.push("Today's schedule preview is unavailable.");
      else parts.push(`${formatCount(todayRows.length)} schedule(s) on today's run sheet.`);
      if (!ministriesData?.unavailable) parts.push(`${formatCount(ministries.length)} ministry setup item(s) loaded.`);
      el.operationsVolunteersMeta.textContent = parts.join(" ");
    }

    if (el.operationsVolunteersFocusTitle || el.operationsVolunteersFocusMeta || el.operationsVolunteersFocusBadge || el.operationsVolunteersFocusContext) {
      let title = "Review today's volunteer teams before the service starts";
      let meta = "Use this workspace to see who needs support, what is staffed today, and which ministry terms need review next.";
      let context = `${formatCount(todayRows.length)} schedule(s) on today's run sheet.`;
      let badgeLabel = "Volunteer view";
      let badgeClass = "pending";
      if (volunteerData?.unavailable && schedulesData?.unavailable) {
        title = "Volunteer data is unavailable right now";
        meta = "Refresh this tab before working volunteer assignments.";
        context = volunteerData?.error || schedulesData?.error || "Volunteer data is unavailable.";
        badgeLabel = "Unavailable";
        badgeClass = "failed";
      } else if (overloadMembers.length) {
        title = "Support overloaded volunteers before the next run";
        meta = "Start with people carrying too many active roles, then confirm today's run sheet still has the right coverage.";
        context = `${formatCount(overloadMembers.length)} overload alert(s), ${formatCount(todayRows.length)} schedule(s) today, ${formatCount(reviews.length)} term review(s) due.`;
        badgeLabel = "Needs support";
        badgeClass = "failed";
      } else if (todayRows.length) {
        title = "Today's run sheet is ready for review";
        meta = "Check assignments and served counts here, then use the rota section below for fuller schedule detail.";
        context = `${formatCount(todayRows.length)} schedule(s) today with ${formatCount(todayRows.reduce((sum, row) => sum + Number(row?.assignmentCount || 0), 0))} assignment(s).`;
        badgeLabel = "Run sheet ready";
        badgeClass = "paid";
      } else if (reviews.length) {
        title = "Volunteer term reviews need attention";
        meta = "No urgent overload is showing, but ministry terms are coming due and should be reviewed soon.";
        context = `${formatCount(reviews.length)} term review(s) due across ${formatCount(ministries.length)} ministry setup item(s).`;
        badgeLabel = "Reviews due";
        badgeClass = "pending";
      } else {
        title = "Volunteer teams look steady";
        meta = "Keep an eye on the run sheet and ministry setup here, even when nothing urgent is flashing.";
        context = `${formatCount(ministries.length)} ministry setup item(s), ${formatCount(roles.length)} role setup item(s), and ${formatCount(auditLogs.length)} recent activity row(s) loaded.`;
        badgeLabel = "Steady";
        badgeClass = "paid";
      }
      if (el.operationsVolunteersFocusTitle) el.operationsVolunteersFocusTitle.textContent = title;
      if (el.operationsVolunteersFocusMeta) el.operationsVolunteersFocusMeta.textContent = meta;
      if (el.operationsVolunteersFocusContext) el.operationsVolunteersFocusContext.textContent = context;
      if (el.operationsVolunteersFocusBadge) {
        el.operationsVolunteersFocusBadge.className = `badge ${badgeClass}`;
        el.operationsVolunteersFocusBadge.textContent = badgeLabel;
      }
    }

    if (el.operationsVolunteersBody) {
      if (!overloadMembers.length) {
        renderEmpty(
          el.operationsVolunteersBody,
          3,
          volunteerData?.unavailable ? volunteerData?.error || "Volunteer insights are unavailable." : "No overload alerts right now."
        );
      } else {
        renderRowsWithFragment(
          el.operationsVolunteersBody,
          overloadMembers.slice(0, 8).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.memberName || row.memberId || "Volunteer"));
            tr.appendChild(createTableCell(formatCount(row.activeRoles || 0)));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(Number(row.activeRoles || 0) >= 4 ? "failed" : "pending", Number(row.activeRoles || 0) >= 4 ? "Overload" : "High load"));
            tr.appendChild(statusTd);
            return tr;
          })
        );
      }
    }

    if (el.operationsVolunteerScheduleBody) {
      if (!todayRows.length) {
        renderEmpty(
          el.operationsVolunteerScheduleBody,
          4,
          schedulesData?.unavailable ? schedulesData?.error || "Schedules are unavailable." : "No schedules today."
        );
      } else {
        renderRowsWithFragment(
          el.operationsVolunteerScheduleBody,
          todayRows.slice(0, 8).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.title || row.ministryName || "Schedule"));
            tr.appendChild(createTableCell(formatCount(row.assignmentCount || 0)));
            tr.appendChild(createTableCell(formatCount(row.servedCount || 0)));
            tr.appendChild(createTableCell(formatCount(row.noShowCount || 0)));
            return tr;
          })
        );
      }
    }

    if (el.operationsVolunteerMinistriesBody) {
      if (!ministries.length) {
        renderEmpty(
          el.operationsVolunteerMinistriesBody,
          4,
          ministriesData?.unavailable ? ministriesData?.error || "Ministries are unavailable." : "No ministries configured yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsVolunteerMinistriesBody,
          ministries.slice(0, 10).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.name || "Ministry"));
            tr.appendChild(createTableCell(row.campusName || "Main / Unassigned"));
            tr.appendChild(createTableCell(formatCount(row.roleCount || 0)));
            tr.appendChild(createTableCell(formatCount(row.activeVolunteerCount || 0)));
            return tr;
          })
        );
      }
    }

    if (el.operationsVolunteerRolesBody) {
      if (!roles.length) {
        renderEmpty(
          el.operationsVolunteerRolesBody,
          4,
          rolesData?.unavailable ? rolesData?.error || "Roles are unavailable." : "No ministry roles configured yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsVolunteerRolesBody,
          roles.slice(0, 10).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.roleName || "Role"));
            tr.appendChild(createTableCell(row.ministryName || "Ministry"));
            tr.appendChild(createTableCell(`${formatCount(row.defaultTermMonths || 0)} mo`));
            tr.appendChild(createTableCell(formatCount(row.activeTermsCount || 0)));
            return tr;
          })
        );
      }
    }

    if (el.operationsVolunteerReviewsBody) {
      if (!reviews.length) {
        renderEmpty(
          el.operationsVolunteerReviewsBody,
          4,
          reviewsData?.unavailable ? reviewsData?.error || "Reviews are unavailable." : "No volunteer reviews due right now."
        );
      } else {
        renderRowsWithFragment(
          el.operationsVolunteerReviewsBody,
          reviews.slice(0, 10).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.memberName || row.memberId || "Volunteer"));
            tr.appendChild(createTableCell(row.ministryRoleName || row.ministryName || "Role"));
            tr.appendChild(createTableCell(formatDateOnly(row.endDate)));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(row.status), String(row.status || "ACTIVE")));
            tr.appendChild(statusTd);
            return tr;
          })
        );
      }
    }

    if (el.operationsVolunteerAuditBody) {
      if (!auditLogs.length) {
        renderEmpty(
          el.operationsVolunteerAuditBody,
          3,
          auditData?.unavailable ? auditData?.error || "Audit history is unavailable." : "No recent audit activity."
        );
      } else {
        renderRowsWithFragment(
          el.operationsVolunteerAuditBody,
          auditLogs.slice(0, 10).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(formatDate(row.createdAt)));
            tr.appendChild(createTableCell(labelizeToken(row.action, "Action")));
            tr.appendChild(createTableCell(row.actorName || row.actorMemberRef || "System"));
            return tr;
          })
        );
      }
    }
  }

  function renderOperationsSchedules(schedulesData) {
    const schedules = Array.isArray(schedulesData?.schedules) ? schedulesData.schedules : [];
    const todayIso = isoTodayLocal();
    const todayRows = schedules.filter((row) => String(row?.scheduleDate || "") === todayIso);
    const todaySummary = todayRows.reduce(
      (acc, row) => {
        acc.assignments += Number(row?.assignmentCount || 0);
        acc.served += Number(row?.servedCount || 0);
        acc.noShow += Number(row?.noShowCount || 0);
        return acc;
      },
      { assignments: 0, served: 0, noShow: 0 }
    );

    if (el.operationsSchedulesToday) el.operationsSchedulesToday.textContent = formatCount(todayRows.length);
    if (el.operationsSchedulesAssignments) el.operationsSchedulesAssignments.textContent = formatCount(todaySummary.assignments);
    if (el.operationsSchedulesServed) el.operationsSchedulesServed.textContent = formatCount(todaySummary.served);
    if (el.operationsSchedulesNoShow) el.operationsSchedulesNoShow.textContent = formatCount(todaySummary.noShow);

    if (el.operationsSchedulesMeta) {
      el.operationsSchedulesMeta.textContent = schedulesData?.unavailable
        ? schedulesData?.error || "Schedules are unavailable right now."
        : todayRows.length
          ? `${formatCount(todayRows.length)} schedule(s) on today’s run sheet. ${formatCount(todaySummary.assignments)} assignment(s), ${formatCount(todaySummary.served)} served, ${formatCount(todaySummary.noShow)} no-show.`
          : `${formatCount(schedules.length)} schedule(s) loaded.`;
    }

    if (el.operationsSchedulesBody) {
      if (!schedules.length) {
        renderEmpty(
          el.operationsSchedulesBody,
          5,
          schedulesData?.unavailable ? schedulesData?.error || "Schedules are unavailable." : "No schedules created yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsSchedulesBody,
          schedules.slice(0, 12).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.title || "Schedule"));
            tr.appendChild(createTableCell(formatDateOnly(row.scheduleDate)));
            tr.appendChild(createTableCell(row.ministryName || row.serviceName || "Ministry"));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(row.status), String(row.status || "DRAFT")));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(formatCount(row.assignmentCount || 0)));
            return tr;
          })
        );
      }
    }
  }

  function renderOperationsGroups(groupsData, membersData, meetingsData) {
    const groups = Array.isArray(groupsData?.groups) ? groupsData.groups : [];
    state.operationsGroupRows = groups;
    const members = Array.isArray(membersData?.members) ? membersData.members : [];
    const meetings = Array.isArray(meetingsData?.meetings) ? meetingsData.meetings : [];
    const selectedGroup = groups.find((row) => String(row?.id || "") === String(state.operationsGroupId || "")) || null;
    const totalMembers = groups.reduce((sum, row) => sum + Number(row?.memberCount || 0), 0);
    const activeGroups = groups.filter((row) => row?.active !== false);

    const formatOperationsGroupMeetLabel = (row) => {
      const rawValue =
        row?.meetingDay ||
        row?.meetingSchedule ||
        row?.scheduleLabel ||
        row?.defaultLocation ||
        "";
      const value = String(rawValue || "").trim();
      if (!value) return "Schedule pending";
      if (value.toLowerCase().startsWith("every ")) return value;
      return value;
    };

    if (el.operationsGroupsTotal) el.operationsGroupsTotal.textContent = formatCount(groups.length);
    if (el.operationsGroupsActive) el.operationsGroupsActive.textContent = formatCount(activeGroups.length);
    if (el.operationsGroupsMembers) el.operationsGroupsMembers.textContent = formatCount(totalMembers);
    if (el.operationsGroupsMeetings) el.operationsGroupsMeetings.textContent = formatCount(meetings.length);
    if (el.operationsGroupsCount) {
      el.operationsGroupsCount.textContent = `${formatCount(groups.length)} group${groups.length === 1 ? "" : "s"}`;
    }

    if (el.operationsGroupsMeta) {
      el.operationsGroupsMeta.textContent = groupsData?.unavailable
        ? groupsData?.error || "Groups are unavailable right now."
        : "Keep groups, leaders, members, and meetings together without mixing them into care follow-ups.";
    }

    if (el.operationsGroupsBody) {
      if (!groups.length) {
        renderEmpty(
          el.operationsGroupsBody,
          5,
          groupsData?.unavailable ? groupsData?.error || "Groups are unavailable." : "No groups created yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsGroupsBody,
          groups.slice(0, 12).map((row) => {
            const tr = document.createElement("tr");
            tr.className = "interactive-row";
            tr.dataset.groupId = String(row.id || "");
            tr.tabIndex = 0;
            tr.setAttribute("role", "button");
            tr.setAttribute("aria-label", `Open ${row.name || "group"}`);
            tr.appendChild(createTableCell(row.name || "Group"));
            tr.appendChild(createTableCell(row.leaderName || "Unassigned"));
            tr.appendChild(createTableCell(formatCount(row.memberCount || 0)));
            tr.appendChild(createTableCell(formatOperationsGroupMeetLabel(row)));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(row.active === false ? "inactive" : "active", row.active === false ? "Paused" : "Active"));
            tr.appendChild(statusTd);
            return tr;
          })
        );
      }
    }

    if (el.operationsGroupDetailMeta) {
      if (!selectedGroup) {
        el.operationsGroupDetailMeta.textContent = groups.length
          ? "Select a group to see members and meetings."
          : "Create a group to start organizing members and meetings.";
      } else {
        el.operationsGroupDetailMeta.textContent = formatContactLine(
          selectedGroup.name,
          selectedGroup.leaderName ? `Leader: ${selectedGroup.leaderName}` : "",
          selectedGroup.defaultLocation ? `Location: ${selectedGroup.defaultLocation}` : ""
        );
      }
    }

    if (el.operationsGroupToggleBtn) {
      el.operationsGroupToggleBtn.disabled = !selectedGroup;
      el.operationsGroupToggleBtn.textContent = selectedGroup?.active === false ? "Restore group" : "Pause group";
    }

    if (el.operationsGroupMembersBody) {
      if (!selectedGroup) {
        renderEmpty(el.operationsGroupMembersBody, 4, "No group selected yet.");
      } else if (!members.length) {
        renderEmpty(
          el.operationsGroupMembersBody,
          4,
          membersData?.unavailable ? membersData?.error || "Group members are unavailable." : "No members added to this group yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsGroupMembersBody,
          members.slice(0, 12).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.fullName || row.memberId || "Member"));
            tr.appendChild(createTableCell(labelizeToken(row.role, "Member")));
            tr.appendChild(createTableCell(formatContactLine(row.phone, row.email) || "-"));
            tr.appendChild(createTableCell(formatDateOnly(row.joinedOn || row.createdAt)));
            return tr;
          })
        );
      }
    }

    if (el.operationsGroupMeetingsBody) {
      if (!selectedGroup) {
        renderEmpty(el.operationsGroupMeetingsBody, 4, "No group selected yet.");
      } else if (!meetings.length) {
        renderEmpty(
          el.operationsGroupMeetingsBody,
          4,
          meetingsData?.unavailable ? meetingsData?.error || "Meetings are unavailable." : "No meetings logged for this group yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsGroupMeetingsBody,
          meetings.slice(0, 12).map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(formatDateOnly(row.meetingDate)));
            tr.appendChild(createTableCell(row.location || selectedGroup?.defaultLocation || "-"));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(row.status), String(row.status || "SCHEDULED")));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(formatCount(row.attendanceCount || row.presentCount || 0)));
            return tr;
          })
        );
      }
    }
  }

  function renderOperationsChildren(childrenData, checkinsData) {
    const children = Array.isArray(childrenData?.children) ? childrenData.children : [];
    const checkIns = Array.isArray(checkinsData?.checkIns) ? checkinsData.checkIns : [];
    const filteredChildren = filterOperationsChildrenRows(children);
    const checkedOutCount =
      Number.isFinite(Number(checkinsData?.summary?.checkedOutCount)) ? Number(checkinsData.summary.checkedOutCount) : 0;
    const checkedInCount =
      Number.isFinite(Number(checkinsData?.summary?.checkedInCount))
        ? Number(checkinsData.summary.checkedInCount)
        : checkIns.filter((row) => String(row?.status || "").trim().toUpperCase() !== "CHECKED_OUT").length;
    const householdCount = children.filter((row) => String(row?.source || "").toUpperCase() === "HOUSEHOLD").length;
    const walkInCount = children.filter((row) => String(row?.source || "").toUpperCase() === "WALK_IN").length;
    state.operationsChildrenRows = children;
    state.operationsChildrenCheckInRows = checkIns;
    state.operationsChildrenService = checkinsData?.service || null;
    writeOperationsChildrenFilters();
    renderOperationsChildrenEditor();
    renderOperationsChildrenFocus(checkinsData, checkIns, checkedInCount, checkedOutCount);

    if (el.operationsChildrenProfiles) el.operationsChildrenProfiles.textContent = formatCount(children.length);
    if (el.operationsChildrenHousehold) el.operationsChildrenHousehold.textContent = formatCount(householdCount);
    if (el.operationsChildrenWalkIns) el.operationsChildrenWalkIns.textContent = formatCount(walkInCount);
    if (el.operationsChildrenOpenCheckins) el.operationsChildrenOpenCheckins.textContent = formatCount(checkIns.length);

    if (el.operationsChildrenMeta) {
      const parts = [];
      if (childrenData?.unavailable) {
        if (checkIns.length) {
          parts.push("Household child profiles are unavailable right now.");
          parts.push(`Showing ${formatCount(checkIns.length)} child(ren) from the current service roster instead.`);
        } else {
          parts.push(childrenData?.error || "Children list is unavailable right now.");
        }
      } else {
        parts.push(`${formatCount(children.length)} child record(s) loaded.`);
      }
      if (!checkinsData?.unavailable && checkinsData?.service?.serviceName) {
        parts.push(
          `${checkinsData.service.serviceName}: ${formatCount(checkedInCount)} checked in, ${formatCount(checkedOutCount)} checked out.`
        );
      }
      el.operationsChildrenMeta.textContent = parts.join(" ");
    }

    if (el.operationsChildrenListMeta) {
      if (!children.length) {
        el.operationsChildrenListMeta.textContent = childrenData?.unavailable
          ? "Household and walk-in child records are unavailable right now."
          : "No household or walk-in child records yet.";
      } else if (operationsChildrenFiltersActive()) {
        el.operationsChildrenListMeta.textContent = `Showing ${formatCount(filteredChildren.length)} of ${formatCount(children.length)} child record(s).`;
      } else {
        el.operationsChildrenListMeta.textContent = `${formatCount(children.length)} child record(s) across household profiles and walk-ins.`;
      }
    }

    if (el.operationsChildrenRosterMeta) {
      if (checkinsData?.unavailable) {
        el.operationsChildrenRosterMeta.textContent = checkinsData?.error || "Children check-ins are unavailable right now.";
      } else if (checkinsData?.service?.serviceName) {
        el.operationsChildrenRosterMeta.textContent = `${operationsDeskServiceLabel(checkinsData.service)}. ${formatCount(checkedInCount)} checked in, ${formatCount(checkedOutCount)} checked out.`;
      } else {
        el.operationsChildrenRosterMeta.textContent = "Open the kids desk to keep today's roster moving.";
      }
    }

    if (el.operationsChildrenBody) {
      if (!children.length) {
        renderEmpty(
          el.operationsChildrenBody,
          5,
          childrenData?.unavailable && checkIns.length
              ? "Household child profiles are unavailable on this deploy. Use the current service roster on the right."
            : childrenData?.unavailable
              ? childrenData?.error || "Children list is unavailable."
              : "No household or walk-in child records yet."
        );
      } else if (!filteredChildren.length) {
        renderEmpty(el.operationsChildrenBody, 5, "No child records match the current filters.");
      } else {
        renderRowsWithFragment(
          el.operationsChildrenBody,
          filteredChildren.map((row) => {
            const tr = document.createElement("tr");
            const rowKey = operationsChildRowKey(row);
            const canEdit = String(row?.source || "").toUpperCase() === "HOUSEHOLD" || isEditableWalkInChildRow(row);
            tr.appendChild(createTableCell(row.childName || row.childMemberName || "Child"));
            tr.appendChild(createTableCell(row.parentMemberName || row.parentName || "-"));
            tr.appendChild(createTableCell(labelizeToken(row.source, "Unknown")));
            tr.appendChild(createTableCell(formatDate(row.lastSeenAt || row.updatedAt || row.createdAt)));
            const actionsTd = document.createElement("td");
            actionsTd.className = "member-actions-cell";
            const actions = document.createElement("div");
            actions.className = "actions-cell";
            const checkinBtn = document.createElement("button");
            checkinBtn.className = "btn ghost";
            checkinBtn.type = "button";
            checkinBtn.dataset.childProfileAction = "checkin";
            checkinBtn.dataset.id = rowKey;
            checkinBtn.textContent = "Check in";
            actions.appendChild(checkinBtn);
            if (canEdit) {
              const editBtn = document.createElement("button");
              editBtn.className = "btn ghost";
              editBtn.type = "button";
              editBtn.dataset.childProfileAction = "edit";
              editBtn.dataset.id = rowKey;
              editBtn.textContent = "Edit";
              actions.appendChild(editBtn);
            } else {
              const note = document.createElement("span");
              note.className = "table-note";
              note.textContent = "Use Add child profile to save this child.";
              actions.appendChild(note);
            }
            actionsTd.appendChild(actions);
            tr.appendChild(actionsTd);
            return tr;
          })
        );
      }
    }

    if (el.operationsChildrenCheckinsBody) {
      if (!checkIns.length) {
        renderEmpty(
          el.operationsChildrenCheckinsBody,
          5,
          checkinsData?.unavailable ? checkinsData?.error || "Children check-ins are unavailable." : "No children in the current service roster yet."
        );
      } else {
        renderRowsWithFragment(
          el.operationsChildrenCheckinsBody,
          checkIns.map((row) => {
            const tr = document.createElement("tr");
            const status = String(row?.status || "").trim().toUpperCase() || "CHECKED_IN";
            const lastMovement = row?.checkedOutAt || row?.checkedInAt || row?.createdAt || null;
            tr.appendChild(createTableCell(row.childName || row.childMemberName || "Child"));
            tr.appendChild(createTableCell(row.parentName || row.parentMemberName || "-"));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(workspaceBadgeClass(status), labelizeToken(status, "Checked in")));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(formatDate(lastMovement)));
            const actionsTd = document.createElement("td");
            actionsTd.className = "member-actions-cell";
            const actions = document.createElement("div");
            actions.className = "actions-cell";
            if (status === "CHECKED_OUT") {
              const note = document.createElement("span");
              note.className = "table-note";
              note.textContent = "Checked out";
              actions.appendChild(note);
            } else {
              const button = document.createElement("button");
              button.className = "btn ghost";
              button.type = "button";
              button.dataset.childCheckinAction = "pickup";
              button.dataset.id = String(row.id || "");
              button.textContent = "Pickup";
              actions.appendChild(button);
            }
            actionsTd.appendChild(actions);
            tr.appendChild(actionsTd);
            return tr;
          })
        );
      }
    }

    if (String(state.operationsDesk?.serviceId || "") === String(checkinsData?.service?.id || "")) {
      state.operationsDesk.kidsCheckIns = checkIns;
      state.operationsDesk.kidsCheckInsUnavailable = !!checkinsData?.unavailable;
      state.operationsDesk.kidsCheckInsError = String(checkinsData?.error || "").trim();
      renderOperationsDeskKidsPickupOptions();
    }
  }

  function renderOperationsChildrenFocus(checkinsData, checkIns, checkedInCount, checkedOutCount) {
    const service = checkinsData?.service || null;
    const hasRoster = Array.isArray(checkIns) && checkIns.length > 0;
    const unavailable = !!checkinsData?.unavailable;
    if (el.operationsChildrenFocusKicker) {
      el.operationsChildrenFocusKicker.textContent = service?.serviceName ? "Today's children flow" : "Children desk";
    }
    if (el.operationsChildrenFocusTitle) {
      if (service?.serviceName && hasRoster) {
        el.operationsChildrenFocusTitle.textContent = "Keep the live class roster moving";
      } else if (service?.serviceName) {
        el.operationsChildrenFocusTitle.textContent = "Open the kids desk for today's check-in";
      } else {
        el.operationsChildrenFocusTitle.textContent = "Open the kids desk for check-in";
      }
    }
    if (el.operationsChildrenFocusMeta) {
      if (service?.serviceName && hasRoster) {
        el.operationsChildrenFocusMeta.textContent =
          "Use the kids desk for new arrivals and pickup, then use the roster below to track who is still in class.";
      } else if (service?.serviceName) {
        el.operationsChildrenFocusMeta.textContent =
          "Use the kids desk for household lookup, walk-ins, and the first child arrivals for the selected service.";
      } else {
        el.operationsChildrenFocusMeta.textContent =
          "Use the kids desk for household lookup, walk-ins, and child pickup during the current service.";
      }
    }
    if (el.operationsChildrenFocusContext) {
      if (unavailable) {
        el.operationsChildrenFocusContext.textContent =
          checkinsData?.error || "The live children roster is unavailable right now.";
      } else if (service?.serviceName) {
        el.operationsChildrenFocusContext.textContent = `${operationsDeskServiceLabel(service)}. ${formatCount(checkedInCount)} checked in, ${formatCount(checkedOutCount)} checked out.`;
      } else {
        el.operationsChildrenFocusContext.textContent = "No live service roster yet.";
      }
    }
    if (el.operationsChildrenFocusBadge) {
      let badgeClass = "pending";
      let badgeLabel = "Desk ready";
      if (unavailable) {
        badgeClass = "failed";
        badgeLabel = "Roster unavailable";
      } else if (service?.serviceName && hasRoster) {
        badgeClass = "paid";
        badgeLabel = "Roster live";
      } else if (service?.serviceName) {
        badgeClass = "pending";
        badgeLabel = "Ready for check-in";
      }
      el.operationsChildrenFocusBadge.className = `badge ${badgeClass}`;
      el.operationsChildrenFocusBadge.textContent = badgeLabel;
    }
    if (el.operationsChildrenPickupBtn) {
      const canPickup = !unavailable && !!service?.id && hasRoster;
      el.operationsChildrenPickupBtn.disabled = !canPickup;
      el.operationsChildrenPickupBtn.setAttribute("aria-disabled", canPickup ? "false" : "true");
    }
  }

  function rerenderOperationsChildrenFromState() {
    renderOperationsChildren(
      { children: state.operationsChildrenRows || [] },
      {
        checkIns: state.operationsChildrenCheckInRows || [],
        service: state.operationsChildrenService || null,
      }
    );
  }

  function currentOperationsDeskServiceRow() {
    return findOperationsServiceRow(state.operationsDesk?.serviceId) || null;
  }

  function attendanceRowMatchesOperationsService(row, service) {
    if (!row || !service) return false;
    const rowServiceId = String(row?.serviceId || "").trim();
    const serviceId = String(service?.id || "").trim();
    if (rowServiceId && serviceId && rowServiceId === serviceId) return true;

    const rowServiceDate = String(row?.serviceDate || "").trim();
    const serviceDate = String(service?.serviceDate || "").trim();
    if (!rowServiceDate || !serviceDate || rowServiceDate !== serviceDate) return false;

    const rowCampusId = String(row?.campusId || "").trim();
    const serviceCampusId = String(service?.campusId || "").trim();
    if (rowCampusId || serviceCampusId) return rowCampusId === serviceCampusId;
    return true;
  }

  function findOperationsAttendanceRowForService(service) {
    if (!service || !Array.isArray(state.operationsAttendanceRows)) return null;
    return state.operationsAttendanceRows.find((row) => attendanceRowMatchesOperationsService(row, service)) || null;
  }

  function currentOperationsDeskEventRow() {
    return (
      (Array.isArray(state.operationsDesk?.eventRows) ? state.operationsDesk.eventRows : []).find(
        (row) => String(row?.id || "") === String(state.operationsDesk?.eventId || "").trim()
      ) || null
    );
  }

  function currentOperationsDeskChildRow() {
    const selectedKey = String(state.operationsDesk?.kidsSelectedChildKey || "").trim();
    if (!selectedKey) return null;
    return (
      (Array.isArray(state.operationsDesk?.kidsRosterRows) ? state.operationsDesk.kidsRosterRows : []).find(
        (row) => String(row?.selectionKey || row?.id || "").trim() === selectedKey
      ) || null
    );
  }

  function currentOperationsDeskChildCheckInRow() {
    const selectedId = String(state.operationsDesk?.kidsSelectedCheckInId || "").trim();
    if (!selectedId) return null;
    return (
      (Array.isArray(state.operationsDesk?.kidsCheckIns) ? state.operationsDesk.kidsCheckIns : []).find(
        (row) => String(row?.id || "").trim() === selectedId
      ) || null
    );
  }

  function operationsDeskServiceLabel(service) {
    if (!service) return "No service selected";
    const parts = [String(service?.serviceName || "Service").trim() || "Service"];
    const dateLabel = formatDateOnly(service?.serviceDate);
    if (dateLabel && dateLabel !== "-") parts.push(dateLabel);
    const campus = String(service?.campusName || "").trim();
    if (campus) parts.push(campus);
    return parts.join(" | ");
  }

  function operationsServicesDeskModeValue() {
    const mode = normalizeCheckInDeskMode(state.operationsDesk?.mode);
    if (mode === "door") {
      return normalizeCheckInDoorMode(state.operationsDesk?.doorMode) === "visitor" ? "door-visitor" : "door-member";
    }
    if (mode === "registration") return "registration";
    if (mode === "event") return "event";
    if (mode === "kids") {
      return normalizeCheckInKidsAction(state.operationsDesk?.kidsAction) === "pickup" ? "kids-pickup" : "kids-checkin";
    }
    return "door-member";
  }

  function operationsServicesDeskOpenLabel() {
    const mode = normalizeCheckInDeskMode(state.operationsDesk?.mode);
    if (mode === "registration") return "Open registration desk";
    if (mode === "event") return "Open event desk";
    if (mode === "kids") return "Open kids desk";
    return "Open door desk";
  }

  function applyOperationsServicesDeskModeValue(value) {
    const key = String(value || "door-member").trim().toLowerCase();
    if (key === "door-visitor") {
      state.operationsDesk.mode = "door";
      state.operationsDesk.doorMode = "visitor";
      return;
    }
    if (key === "registration") {
      state.operationsDesk.mode = "registration";
      return;
    }
    if (key === "event") {
      state.operationsDesk.mode = "event";
      return;
    }
    if (key === "kids-checkin") {
      state.operationsDesk.mode = "kids";
      state.operationsDesk.kidsAction = "checkin";
      return;
    }
    if (key === "kids-pickup") {
      state.operationsDesk.mode = "kids";
      state.operationsDesk.kidsAction = "pickup";
      return;
    }
    state.operationsDesk.mode = "door";
    state.operationsDesk.doorMode = "member";
  }

  function syncOperationsServicesSummaryCard() {
    const service = currentOperationsDeskServiceRow();
    const summary = state.operationsDesk?.liveData?.summary || {};
    const matchingAttendanceRow = findOperationsAttendanceRowForService(service);
    const liveCheckedInValue = Number.isFinite(Number(summary?.total))
      ? Number(summary.total)
      : 0;
    const recordedCheckedInValue = Number.isFinite(Number(summary?.attendanceTotal))
      ? Number(summary.attendanceTotal)
      : Number(service?.attendanceTotal || 0);
    const serviceCheckedInValue = Number(service?.checkInsCount || 0);
    const attendanceRowCheckedInValue = Number(matchingAttendanceRow?.totalAttendance || 0);
    const checkedInValue = Math.max(
      liveCheckedInValue,
      recordedCheckedInValue,
      serviceCheckedInValue,
      attendanceRowCheckedInValue,
      0
    );
    const liveChildrenValue = Number.isFinite(Number(summary?.childrenCheckIns))
      ? Number(summary.childrenCheckIns)
      : 0;
    const recordedChildrenValue = Number.isFinite(Number(summary?.attendanceChildrenCount))
      ? Number(summary.attendanceChildrenCount)
      : Number(service?.attendanceChildrenCount || 0);
    const serviceChildrenValue = Number(service?.childrenCheckInsCount || 0);
    const attendanceRowChildrenValue = Number(matchingAttendanceRow?.childrenCount || 0);
    const childrenValue = Math.max(
      liveChildrenValue,
      recordedChildrenValue,
      serviceChildrenValue,
      attendanceRowChildrenValue,
      0
    );

    if (el.operationsServicesModeSelect) {
      el.operationsServicesModeSelect.value = operationsServicesDeskModeValue();
    }
    if (el.operationsServicesDeskOpenBtn) {
      el.operationsServicesDeskOpenBtn.textContent = operationsServicesDeskOpenLabel();
    }
    if (el.operationsServicesQuickMeta) {
      if (state.operationsDesk?.liveLoading) {
        el.operationsServicesQuickMeta.textContent = "Loading current service session.";
      } else if (state.operationsDesk?.liveData?.unavailable) {
        el.operationsServicesQuickMeta.textContent = String(state.operationsDesk.liveData?.error || "Current service session is unavailable.");
      } else if (service?.id) {
        el.operationsServicesQuickMeta.textContent = operationsDeskServiceLabel(service);
      } else {
        el.operationsServicesQuickMeta.textContent = "Select a service to start the desk.";
      }
    }
    if (el.operationsServicesQuickPrimary) {
      el.operationsServicesQuickPrimary.textContent = formatCount(checkedInValue);
    }
    if (el.operationsServicesQuickSecondary) {
      el.operationsServicesQuickSecondary.textContent = formatCount(childrenValue);
    }
  }

  function operationsDeskEventLabel(eventRow) {
    if (!eventRow) return "Select an event";
    const parts = [String(eventRow?.title || "Event").trim() || "Event"];
    const startsAt = formatDate(eventRow?.startsAt);
    if (startsAt && startsAt !== "-") parts.push(startsAt);
    const venue = String(eventRow?.venue || "").trim();
    if (venue) parts.push(venue);
    return parts.join(" | ");
  }

  function operationsDeskChildLabel(row) {
    if (!row) return "Select a child";
    const childName = String(row?.childName || row?.childMemberName || "Child").trim() || "Child";
    const parentName = String(row?.parentMemberName || row?.parentName || "").trim();
    const source = labelizeToken(row?.source || "", "");
    const parts = [childName];
    if (parentName) parts.push(parentName);
    if (source) parts.push(source);
    return parts.join(" | ");
  }

  function operationsDeskChildCheckInLabel(row) {
    if (!row) return "Select an open check-in";
    const childName = String(row?.childName || row?.childMemberName || "Child").trim() || "Child";
    const parentName = String(row?.parentName || row?.parentMemberName || "").trim();
    const checkedIn = formatDate(row?.checkedInAt || row?.createdAt);
    const parts = [childName];
    if (parentName) parts.push(parentName);
    if (checkedIn && checkedIn !== "-") parts.push(checkedIn);
    return parts.join(" | ");
  }

  function renderOperationsDeskModeButtons() {
    $$("[data-checkin-desk-mode]").forEach((button) => {
      const mode = normalizeCheckInDeskMode(button.getAttribute("data-checkin-desk-mode"));
      const active = mode === normalizeCheckInDeskMode(state.operationsDesk?.mode);
      button.classList.toggle("is-active", active);
      button.classList.toggle("a", active);
      button.setAttribute("aria-pressed", active ? "true" : "false");
    });
    $$("[data-checkin-door-mode]").forEach((button) => {
      const mode = normalizeCheckInDoorMode(button.getAttribute("data-checkin-door-mode"));
      const active = mode === normalizeCheckInDoorMode(state.operationsDesk?.doorMode);
      button.classList.toggle("is-active", active);
      button.classList.toggle("a", active);
      button.setAttribute("aria-pressed", active ? "true" : "false");
    });
    $$("[data-checkin-kids-action]").forEach((button) => {
      const actionName = normalizeCheckInKidsAction(button.getAttribute("data-checkin-kids-action"));
      const active = actionName === normalizeCheckInKidsAction(state.operationsDesk?.kidsAction);
      button.classList.toggle("is-active", active);
      button.classList.toggle("a", active);
      button.setAttribute("aria-pressed", active ? "true" : "false");
    });
  }

  function renderOperationsDeskServiceSelect() {
    if (!el.operationsDeskServiceSelect) return;
    const rows = (Array.isArray(state.operationsServiceRows) ? state.operationsServiceRows : []).filter(
      (row) => !isConnectGroupServiceRow(row)
    );

    if (!rows.length) {
      fillSelectWithSingleOption(el.operationsDeskServiceSelect, "No services available", true);
      state.operationsDesk.serviceId = "";
      return;
    }

    let selectedId = String(state.operationsDesk?.serviceId || "").trim();
    if (!rows.some((row) => String(row?.id || "") === selectedId)) {
      selectedId = String(rows[0]?.id || "").trim();
      state.operationsDesk.serviceId = selectedId;
    }

    fillSelectWithOptions(
      el.operationsDeskServiceSelect,
      rows,
      (row) => row?.id || "",
      (row) => operationsDeskServiceLabel(row),
      selectedId
    );
  }

  function renderOperationsDeskEventSelect() {
    if (!el.operationsDeskEventSelect) return;
    if (state.operationsDesk.eventsLoading) {
      fillSelectWithSingleOption(el.operationsDeskEventSelect, "Loading events...", true);
      return;
    }

    const rows = Array.isArray(state.operationsDesk?.eventRows) ? state.operationsDesk.eventRows : [];
    if (!rows.length) {
      const label = state.operationsDesk.eventsUnavailable
        ? state.operationsDesk.eventsError || "Events unavailable"
        : "No published events found";
      fillSelectWithSingleOption(el.operationsDeskEventSelect, label, true);
      state.operationsDesk.eventId = "";
      return;
    }

    let selectedId = String(state.operationsDesk?.eventId || "").trim();
    if (!rows.some((row) => String(row?.id || "") === selectedId)) {
      selectedId = String(rows[0]?.id || "").trim();
      state.operationsDesk.eventId = selectedId;
    }

    fillSelectWithOptions(
      el.operationsDeskEventSelect,
      rows,
      (row) => row?.id || "",
      (row) => operationsDeskEventLabel(row),
      selectedId
    );
  }

  function renderOperationsDeskKidsRoster() {
    if (!el.operationsDeskKidsChildSelect) return;
    if (el.operationsDeskKidsSourceSelect) {
      el.operationsDeskKidsSourceSelect.value = String(state.operationsDesk?.kidsRosterSource || "HOUSEHOLD");
    }
    if (el.operationsDeskKidsParentRefInput) {
      el.operationsDeskKidsParentRefInput.value = String(state.operationsDesk?.kidsRosterParentRef || "");
    }

    if (state.operationsDesk.kidsRosterLoading) {
      if (el.operationsDeskKidsRosterMeta) el.operationsDeskKidsRosterMeta.textContent = "Loading children roster...";
      fillSelectWithSingleOption(el.operationsDeskKidsChildSelect, "Loading children...", true);
      return;
    }

    const rows = Array.isArray(state.operationsDesk?.kidsRosterRows) ? state.operationsDesk.kidsRosterRows : [];
    if (el.operationsDeskKidsRosterMeta) {
      if (state.operationsDesk.kidsRosterUnavailable) {
        el.operationsDeskKidsRosterMeta.textContent = state.operationsDesk.kidsRosterError || "Children roster is unavailable right now.";
      } else {
        el.operationsDeskKidsRosterMeta.textContent = rows.length
          ? `${formatCount(rows.length)} child profile(s) ready for the kids desk.`
          : "Load a household roster or leave the saved child blank to capture a walk-in child.";
      }
    }

    if (!rows.length) {
      fillSelectWithSingleOption(el.operationsDeskKidsChildSelect, "No saved child selected", false);
      state.operationsDesk.kidsSelectedChildKey = "";
      return;
    }

    let selectedKey = String(state.operationsDesk?.kidsSelectedChildKey || "").trim();
    if (!rows.some((row) => String(row?.selectionKey || row?.id || "").trim() === selectedKey)) {
      selectedKey = "";
      state.operationsDesk.kidsSelectedChildKey = "";
    }

    const firstOption = document.createElement("option");
    firstOption.value = "";
    firstOption.textContent = "Use walk-in fields instead";
    const fragment = document.createDocumentFragment();
    fragment.appendChild(firstOption);
    rows.forEach((row) => {
      const option = document.createElement("option");
      option.value = String(row?.selectionKey || row?.id || "").trim();
      option.textContent = operationsDeskChildLabel(row);
      fragment.appendChild(option);
    });
    el.operationsDeskKidsChildSelect.replaceChildren(fragment);
    el.operationsDeskKidsChildSelect.disabled = false;
    el.operationsDeskKidsChildSelect.value = selectedKey;
  }

  function renderOperationsDeskKidsPickupOptions() {
    if (!el.operationsDeskKidsPickupSelect) return;
    if (state.operationsDesk.kidsCheckInsLoading) {
      fillSelectWithSingleOption(el.operationsDeskKidsPickupSelect, "Loading open check-ins...", true);
      return;
    }

    const rows = Array.isArray(state.operationsDesk?.kidsCheckIns) ? state.operationsDesk.kidsCheckIns : [];
    if (!rows.length) {
      const label = state.operationsDesk.kidsCheckInsUnavailable
        ? state.operationsDesk.kidsCheckInsError || "Children check-ins unavailable"
        : "No open child check-ins for this service";
      fillSelectWithSingleOption(el.operationsDeskKidsPickupSelect, label, true);
      state.operationsDesk.kidsSelectedCheckInId = "";
      return;
    }

    let selectedId = String(state.operationsDesk?.kidsSelectedCheckInId || "").trim();
    if (!rows.some((row) => String(row?.id || "").trim() === selectedId)) {
      selectedId = String(rows[0]?.id || "").trim();
      state.operationsDesk.kidsSelectedCheckInId = selectedId;
    }

    fillSelectWithOptions(
      el.operationsDeskKidsPickupSelect,
      rows,
      (row) => row?.id || "",
      (row) => operationsDeskChildCheckInLabel(row),
      selectedId
    );
  }

  function renderOperationsDeskResult() {
    if (!el.operationsDeskResult) return;
    const result = state.operationsDesk?.result || null;
    if (!result) {
      el.operationsDeskResult.className = "empty-state";
      el.operationsDeskResult.textContent = "Choose a desk flow or use a row action below to prefill the next step.";
      return;
    }

    const tone = String(result?.tone || "info").trim().toLowerCase();
    const title = String(result?.title || "Desk update").trim() || "Desk update";
    const message = String(result?.message || "").trim();
    const context = String(result?.context || "").trim();
    const pills = Array.isArray(result?.pills) ? result.pills.filter(Boolean) : [];

    el.operationsDeskResult.className = `operations-desk-result operations-desk-result-${tone}`;
    const fragment = document.createDocumentFragment();
    const kicker = document.createElement("div");
    kicker.className = "operations-desk-result-kicker";
    kicker.textContent = labelizeToken(tone, "Info");
    fragment.appendChild(kicker);
    const heading = document.createElement("h4");
    heading.textContent = title;
    fragment.appendChild(heading);
    if (message) {
      const para = document.createElement("p");
      para.textContent = message;
      fragment.appendChild(para);
    }
    if (context) {
      const meta = createMetaLineNode(context);
      fragment.appendChild(meta);
    }
    if (pills.length) {
      const wraps = document.createElement("div");
      wraps.className = "operations-desk-result-pills";
      pills.forEach((pill) => {
        const span = document.createElement("span");
        span.className = `badge ${String(pill.tone || "info")}`;
        span.textContent = String(pill.label || "");
        wraps.appendChild(span);
      });
      fragment.appendChild(wraps);
    }
    el.operationsDeskResult.replaceChildren(fragment);
  }

  function renderOperationsDeskLiveAttendance() {
    if (!el.operationsDeskLiveBody || !el.operationsDeskLiveSummary || !el.operationsDeskLiveMeta) return;
    if (state.operationsDesk.liveLoading) {
      el.operationsDeskLiveMeta.textContent = "Loading live attendance...";
      el.operationsDeskLiveSummary.replaceChildren();
      renderSkeletonRows(el.operationsDeskLiveBody, 3, 4);
      syncOperationsServicesSummaryCard();
      return;
    }

    const data = state.operationsDesk.liveData || {};
    const service = data?.service || currentOperationsDeskServiceRow() || null;
    const rows = Array.isArray(data?.rows) ? data.rows : [];
    const summary = data?.summary || {};

    if (data?.unavailable) {
      el.operationsDeskLiveMeta.textContent = data?.error || "Live attendance is unavailable right now.";
      el.operationsDeskLiveSummary.replaceChildren();
      renderEmpty(el.operationsDeskLiveBody, 3, data?.error || "Live attendance is unavailable.");
      syncOperationsServicesSummaryCard();
      return;
    }

    if (!service?.id) {
      el.operationsDeskLiveMeta.textContent = "Select a service to load live attendance context.";
      el.operationsDeskLiveSummary.replaceChildren();
      renderEmpty(el.operationsDeskLiveBody, 3, "No service selected yet.");
      syncOperationsServicesSummaryCard();
      return;
    }

    el.operationsDeskLiveMeta.textContent = `${operationsDeskServiceLabel(service)}.`;
    const summaryFragment = document.createDocumentFragment();
    [
      ["Total", formatCount(summary?.total || 0)],
      ["Children", formatCount(summary?.childrenCheckIns || 0)],
      ["Usher desk", formatCount(summary?.usherCount || 0)],
      ["Last update", summary?.lastCheckInAt ? formatDate(summary.lastCheckInAt) : "-"],
    ].forEach(([label, value]) => {
      const card = document.createElement("article");
      card.className = "stat-card";
      const p = document.createElement("p");
      p.textContent = label;
      const h3 = document.createElement("h3");
      h3.textContent = value;
      card.append(p, h3);
      summaryFragment.appendChild(card);
    });
    el.operationsDeskLiveSummary.replaceChildren(summaryFragment);
    syncOperationsServicesSummaryCard();

    if (!rows.length) {
      renderEmpty(el.operationsDeskLiveBody, 3, "No live check-ins for this service yet.");
      return;
    }

    renderRowsWithFragment(
      el.operationsDeskLiveBody,
      rows.slice(0, CHECKIN_DESK_LIVE_LIMIT).map((row) => {
        const tr = document.createElement("tr");
        tr.appendChild(createTableCell(row?.memberName || row?.memberId || "Member"));
        tr.appendChild(createTableCell(labelizeToken(row?.method || "USHER")));
        tr.appendChild(createTableCell(formatDate(row?.checkedInAt || row?.createdAt)));
        return tr;
      })
    );
  }

  function renderOperationsDeskFocus() {
    const mode = normalizeCheckInDeskMode(state.operationsDesk?.mode);
    const doorMode = normalizeCheckInDoorMode(state.operationsDesk?.doorMode);
    const kidsAction = normalizeCheckInKidsAction(state.operationsDesk?.kidsAction);
    const service = currentOperationsDeskServiceRow();
    const eventRow = currentOperationsDeskEventRow();
    const serviceStatus = service ? churchLifeServiceStatus(service) : null;
    const focusByMode = {
      door: {
        kicker: "Current task",
        title: doorMode === "visitor" ? "Capture a first-time visitor at the door" : "Welcome members into the selected service",
        meta:
          doorMode === "visitor"
            ? "Use the visitor desk when a guest needs to be captured quickly before they walk in."
            : "Use the member door desk when a person is already known and just needs to be checked into service.",
        badge: doorMode === "visitor" ? "Visitor check-in" : "Service check-in",
        badgeTone: serviceStatus?.tone || "PENDING",
        context: service?.id ? `${operationsDeskServiceLabel(service)}.` : "Select a service to start."
      },
      registration: {
        kicker: "Current task",
        title: "Register or refresh a member profile",
        meta: "Use this desk when a person needs to be added properly before the team checks them into service.",
        badge: "Member registration",
        badgeTone: "OPEN",
        context: service?.id ? `Working alongside ${operationsDeskServiceLabel(service)}.` : "Registration can be completed before you choose a service."
      },
      event: {
        kicker: "Current task",
        title: "Verify registrations and tickets",
        meta: "Use the event desk for public registrations, ticket scans, and guest arrival on event day.",
        badge: "Event desk",
        badgeTone: String(eventRow?.status || "PENDING").trim().toUpperCase() || "PENDING",
        context: eventRow?.id ? `${operationsDeskEventLabel(eventRow)}.` : "Choose a published event to start checking guests in."
      },
      kids: {
        kicker: "Current task",
        title: kidsAction === "pickup" ? "Record child pickup safely" : "Check children into class",
        meta:
          kidsAction === "pickup"
            ? "Use open child check-ins to complete pickup and keep the class roster accurate."
            : "Load the household or capture a walk-in child before they move into class.",
        badge: kidsAction === "pickup" ? "Child pickup" : "Child check-in",
        badgeTone: serviceStatus?.tone || "PENDING",
        context: service?.id ? `${operationsDeskServiceLabel(service)}.` : "Select a service to start the kids desk."
      },
    };
    const focus = focusByMode[mode] || focusByMode.door;

    if (el.operationsDeskFocusKicker) el.operationsDeskFocusKicker.textContent = focus.kicker;
    if (el.operationsDeskFocusTitle) el.operationsDeskFocusTitle.textContent = focus.title;
    if (el.operationsDeskFocusMeta) el.operationsDeskFocusMeta.textContent = focus.meta;
    if (el.operationsDeskFocusContext) el.operationsDeskFocusContext.textContent = focus.context;
    if (el.operationsDeskFocusBadge) {
      el.operationsDeskFocusBadge.className = `badge ${workspaceBadgeClass(focus.badgeTone)}`;
      el.operationsDeskFocusBadge.textContent = focus.badge;
    }
  }

  function renderOperationsDeskUi() {
    renderOperationsDeskModeButtons();
    renderOperationsDeskServiceSelect();
    renderOperationsDeskEventSelect();
    renderOperationsDeskFocus();
    renderOperationsDeskKidsRoster();
    renderOperationsDeskKidsPickupOptions();
    renderOperationsDeskResult();
    renderOperationsDeskLiveAttendance();

    const mode = normalizeCheckInDeskMode(state.operationsDesk?.mode);
    if (el.operationsDeskDoorPanel) el.operationsDeskDoorPanel.classList.toggle("hidden", mode !== "door");
    if (el.operationsDeskRegistrationPanel) el.operationsDeskRegistrationPanel.classList.toggle("hidden", mode !== "registration");
    if (el.operationsDeskEventPanel) el.operationsDeskEventPanel.classList.toggle("hidden", mode !== "event");
    if (el.operationsDeskKidsPanel) el.operationsDeskKidsPanel.classList.toggle("hidden", mode !== "kids");

    const doorMode = normalizeCheckInDoorMode(state.operationsDesk?.doorMode);
    if (el.operationsDeskDoorMemberForm) el.operationsDeskDoorMemberForm.classList.toggle("hidden", mode !== "door" || doorMode !== "member");
    if (el.operationsDeskDoorVisitorForm) el.operationsDeskDoorVisitorForm.classList.toggle("hidden", mode !== "door" || doorMode !== "visitor");

    const kidsAction = normalizeCheckInKidsAction(state.operationsDesk?.kidsAction);
    if (el.operationsDeskKidsCheckinForm) el.operationsDeskKidsCheckinForm.classList.toggle("hidden", mode !== "kids" || kidsAction !== "checkin");
    if (el.operationsDeskKidsPickupForm) el.operationsDeskKidsPickupForm.classList.toggle("hidden", mode !== "kids" || kidsAction !== "pickup");

    if (el.operationsDeskTitle) {
      const titles = {
        door: "Door desk",
        registration: "Registration desk",
        event: "Event desk",
        kids: "Kids desk",
      };
      el.operationsDeskTitle.textContent = titles[mode] || titles.door;
    }
    if (el.operationsDeskMeta) {
      const copy = {
        door: "Keep arrival moving by checking members in or capturing first-time visitors from the same desk.",
        registration: "Register a member cleanly before check-in so the rest of Church Life has the right record.",
        event: "Stay on top of arrivals by using one desk for registrations, guest verification, and ticket scans.",
        kids: "Keep child check-in and pickup together so the class roster stays current through the day.",
      };
      el.operationsDeskMeta.textContent = copy[mode] || copy.door;
    }
    syncOperationsServicesSummaryCard();
  }

  function resetOperationsDeskForms() {
    if (el.operationsDeskDoorMemberForm) el.operationsDeskDoorMemberForm.reset();
    if (el.operationsDeskDoorVisitorForm) el.operationsDeskDoorVisitorForm.reset();
    if (el.operationsDeskRegistrationForm) el.operationsDeskRegistrationForm.reset();
    if (el.operationsDeskEventForm) el.operationsDeskEventForm.reset();
    if (el.operationsDeskKidsCheckinForm) el.operationsDeskKidsCheckinForm.reset();
    if (el.operationsDeskKidsPickupForm) el.operationsDeskKidsPickupForm.reset();
  }

  function clearOperationsDeskResult() {
    state.operationsDesk.result = null;
    renderOperationsDeskResult();
  }

  function setOperationsDeskResult(result) {
    state.operationsDesk.result = result || null;
    renderOperationsDeskResult();
  }

  function resetOperationsDeskState() {
    const next = createInitialOperationsDeskState();
    next.serviceId = String(state.operationsDesk?.serviceId || "").trim();
    next.liveData = state.operationsDesk?.liveData || next.liveData;
    next.eventRows = Array.isArray(state.operationsDesk?.eventRows) ? state.operationsDesk.eventRows : [];
    next.eventsUnavailable = !!state.operationsDesk?.eventsUnavailable;
    next.eventsError = String(state.operationsDesk?.eventsError || "").trim();
    next.kidsCheckIns = Array.isArray(state.operationsDesk?.kidsCheckIns) ? state.operationsDesk.kidsCheckIns : [];
    next.kidsCheckInsUnavailable = !!state.operationsDesk?.kidsCheckInsUnavailable;
    next.kidsCheckInsError = String(state.operationsDesk?.kidsCheckInsError || "").trim();
    state.operationsDesk = next;
    resetOperationsDeskForms();
    renderOperationsDeskUi();
  }

  async function ensureOperationsDeskServiceSelection(preferredServiceId = "") {
    const preferredId = String(preferredServiceId || state.operationsDesk?.serviceId || "").trim();
    let service = preferredId ? findOperationsServiceRow(preferredId) : null;
    if (!service) {
      service = await pickOperationalService(preferredId);
    }
    state.operationsDesk.serviceId = String(service?.id || "").trim();
    renderOperationsDeskServiceSelect();
    return service || null;
  }

  async function loadOperationsDeskLiveData(preferredServiceId = "") {
    const service = await ensureOperationsDeskServiceSelection(preferredServiceId);
    if (!service?.id) {
      state.operationsDesk.liveLoading = false;
      state.operationsDesk.liveData = {
        service: null,
        rows: [],
        summary: {},
        unavailable: false,
        error: "",
      };
      renderOperationsDeskLiveAttendance();
      return;
    }

    state.operationsDesk.liveLoading = true;
    renderOperationsDeskLiveAttendance();
    const data = await safeWorkspaceRequest(
      () =>
        apiRequest(
          "/api/admin/church-life/check-ins/live" +
            buildQuery({ serviceId: service.id, limit: CHECKIN_DESK_LIVE_LIMIT })
        ),
      {
        service,
        rows: [],
        summary: {},
      }
    );
    state.operationsDesk.liveLoading = false;
    state.operationsDesk.liveData = Object.assign({}, data || {}, {
      service: data?.service || service,
      rows: Array.isArray(data?.rows) ? data.rows : [],
      summary: data?.summary || {},
    });
    renderOperationsDeskLiveAttendance();
  }

  async function loadOperationsDeskEvents() {
    state.operationsDesk.eventsLoading = true;
    renderOperationsDeskEventSelect();
    const data = await safeWorkspaceRequest(
      () =>
        apiRequest(
          "/api/admin/church-life/events" +
            buildQuery({ status: "PUBLISHED", timeScope: "UPCOMING", limit: 40 })
        ),
      {
        events: [],
      }
    );
    state.operationsDesk.eventsLoading = false;
    state.operationsDesk.eventsUnavailable = !!data?.unavailable;
    state.operationsDesk.eventsError = String(data?.error || "").trim();
    state.operationsDesk.eventRows = Array.isArray(data?.events) ? data.events : [];
    renderOperationsDeskEventSelect();
  }

  async function loadOperationsDeskKidsRoster({ parentRef, includeAll, source, selectedChildKey = "" } = {}) {
    const resolvedSource = String(source || state.operationsDesk?.kidsRosterSource || "HOUSEHOLD").trim().toUpperCase();
    const resolvedParentRef =
      typeof parentRef === "string" ? String(parentRef || "").trim() : String(state.operationsDesk?.kidsRosterParentRef || "").trim();
    const shouldIncludeAll =
      typeof includeAll === "boolean" ? includeAll : resolvedSource === "WALK_IN" || !resolvedParentRef || resolvedSource === "ALL";
    state.operationsDesk.kidsRosterSource = resolvedSource;
    state.operationsDesk.kidsRosterParentRef = resolvedParentRef;
    state.operationsDesk.kidsRosterLoading = true;
    renderOperationsDeskKidsRoster();

    const data = await loadAdminChildrenHouseholdData(
      {
        parentRef: resolvedSource === "WALK_IN" ? "" : resolvedParentRef,
        includeAll: shouldIncludeAll ? 1 : "",
        limit: 40,
        source: resolvedSource,
      }
    );
    state.operationsDesk.kidsRosterLoading = false;
    state.operationsDesk.kidsRosterUnavailable = !!data?.unavailable;
    state.operationsDesk.kidsRosterError = String(data?.error || "").trim();
    state.operationsDesk.kidsRosterRows = Array.isArray(data?.children) ? data.children : [];
    state.operationsDesk.kidsSelectedChildKey = String(selectedChildKey || state.operationsDesk.kidsSelectedChildKey || "").trim();
    renderOperationsDeskKidsRoster();
  }

  async function loadOperationsDeskKidsCheckIns(preferredServiceId = "") {
    const service = await ensureOperationsDeskServiceSelection(preferredServiceId);
    if (!service?.id) {
      state.operationsDesk.kidsCheckInsLoading = false;
      state.operationsDesk.kidsCheckInsUnavailable = false;
      state.operationsDesk.kidsCheckInsError = "";
      state.operationsDesk.kidsCheckIns = [];
      renderOperationsDeskKidsPickupOptions();
      return;
    }

    state.operationsDesk.kidsCheckInsLoading = true;
    renderOperationsDeskKidsPickupOptions();
    const data = await safeWorkspaceRequest(
      () =>
        apiRequest(
          "/api/admin/church-life/children-check-ins" +
            buildQuery({ serviceId: service.id, status: "open", limit: 40 })
        ),
      {
        checkIns: [],
        summary: {},
        service,
      }
    );
    state.operationsDesk.kidsCheckInsLoading = false;
    state.operationsDesk.kidsCheckInsUnavailable = !!data?.unavailable;
    state.operationsDesk.kidsCheckInsError = String(data?.error || "").trim();
    state.operationsDesk.kidsCheckIns = Array.isArray(data?.checkIns) ? data.checkIns : [];
    renderOperationsDeskKidsPickupOptions();
  }

  function fillOperationsDeskDoorFields({ memberRef = "", notes = "", visitor = null } = {}) {
    if (el.operationsDeskMemberRefInput) el.operationsDeskMemberRefInput.value = String(memberRef || "").trim();
    if (el.operationsDeskDoorMemberNotesInput) el.operationsDeskDoorMemberNotesInput.value = String(notes || "").trim();
    if (visitor) {
      if (el.operationsDeskVisitorNameInput) el.operationsDeskVisitorNameInput.value = String(visitor.visitorName || "").trim();
      if (el.operationsDeskVisitorPhoneInput) el.operationsDeskVisitorPhoneInput.value = String(visitor.visitorPhone || "").trim();
      if (el.operationsDeskVisitorEmailInput) el.operationsDeskVisitorEmailInput.value = String(visitor.visitorEmail || "").trim();
      if (el.operationsDeskVisitorDateOfBirthInput) el.operationsDeskVisitorDateOfBirthInput.value = toDateInputValue(visitor.visitorDateOfBirth);
      if (el.operationsDeskVisitorAddressInput) el.operationsDeskVisitorAddressInput.value = String(visitor.visitorAddress || "").trim();
      if (el.operationsDeskVisitorCameWithInput) el.operationsDeskVisitorCameWithInput.value = String(visitor.visitorCameWith || "").trim();
      if (el.operationsDeskVisitorHeardAboutInput) {
        el.operationsDeskVisitorHeardAboutInput.value = String(visitor.visitorHeardAbout || "").trim();
      }
      if (el.operationsDeskVisitorNotesInput) el.operationsDeskVisitorNotesInput.value = String(visitor.notes || "").trim();
    }
  }

  function fillOperationsDeskRegistrationFields(member = {}) {
    if (el.operationsDeskRegisterFullNameInput) el.operationsDeskRegisterFullNameInput.value = String(member.fullName || "").trim();
    if (el.operationsDeskRegisterPhoneInput) el.operationsDeskRegisterPhoneInput.value = String(member.phone || "").trim();
    if (el.operationsDeskRegisterEmailInput) el.operationsDeskRegisterEmailInput.value = String(member.email || "").trim();
    if (el.operationsDeskRegisterDateOfBirthInput) el.operationsDeskRegisterDateOfBirthInput.value = toDateInputValue(member.dateOfBirth);
    if (el.operationsDeskRegisterAddressLine1Input) {
      el.operationsDeskRegisterAddressLine1Input.value = String(member.addressLine1 || "").trim();
    }
    if (el.operationsDeskRegisterSuburbInput) el.operationsDeskRegisterSuburbInput.value = String(member.suburb || "").trim();
    if (el.operationsDeskRegisterCityInput) el.operationsDeskRegisterCityInput.value = String(member.city || "").trim();
    if (el.operationsDeskRegisterProvinceInput) el.operationsDeskRegisterProvinceInput.value = String(member.province || "").trim();
    if (el.operationsDeskRegisterPostalCodeInput) {
      el.operationsDeskRegisterPostalCodeInput.value = String(member.postalCode || "").trim();
    }
    if (el.operationsDeskRegisterCountryInput) el.operationsDeskRegisterCountryInput.value = String(member.country || "").trim();
  }

  function fillOperationsDeskKidsWalkInFields(row = {}) {
    if (el.operationsDeskKidsChildNameInput) {
      el.operationsDeskKidsChildNameInput.value = String(row?.childName || row?.childMemberName || "").trim();
    }
    if (el.operationsDeskKidsParentNameInput) {
      el.operationsDeskKidsParentNameInput.value = String(row?.parentMemberName || row?.parentName || "").trim();
    }
    if (el.operationsDeskKidsParentPhoneInput) el.operationsDeskKidsParentPhoneInput.value = String(row?.parentPhone || "").trim();
    if (el.operationsDeskKidsParentEmailInput) el.operationsDeskKidsParentEmailInput.value = String(row?.parentEmail || "").trim();
  }

  function focusOperationsDesk(modeName = state.operationsDesk?.mode) {
    window.setTimeout(() => {
      if (el.operationsCheckinDeskCard) {
        el.operationsCheckinDeskCard.scrollIntoView({ behavior: "smooth", block: "start" });
      }
      const mode = normalizeCheckInDeskMode(modeName);
      if (mode === "registration" && el.operationsDeskRegisterFullNameInput) {
        el.operationsDeskRegisterFullNameInput.focus();
        return;
      }
      if (mode === "event" && el.operationsDeskEventSelect) {
        el.operationsDeskEventSelect.focus();
        return;
      }
      if (mode === "kids") {
        const kidsAction = normalizeCheckInKidsAction(state.operationsDesk?.kidsAction);
        if (kidsAction === "pickup" && el.operationsDeskKidsPickupSelect) {
          el.operationsDeskKidsPickupSelect.focus();
          return;
        }
        if (el.operationsDeskKidsChildSelect) {
          el.operationsDeskKidsChildSelect.focus();
          return;
        }
      }
      if (normalizeCheckInDoorMode(state.operationsDesk?.doorMode) === "visitor" && el.operationsDeskVisitorNameInput) {
        el.operationsDeskVisitorNameInput.focus();
        return;
      }
      if (el.operationsDeskMemberRefInput) {
        el.operationsDeskMemberRefInput.focus();
      }
    }, 120);
  }

  async function openOperationsCheckInDesk(options = {}) {
    const mode = normalizeCheckInDeskMode(options.mode || state.operationsDesk?.mode);
    const doorMode = normalizeCheckInDoorMode(options.doorMode || state.operationsDesk?.doorMode);
    const kidsAction = normalizeCheckInKidsAction(options.kidsAction || state.operationsDesk?.kidsAction);

    if (state.currentTab !== "operations") {
      switchTab("operations", true);
    }
    if (state.operationsView !== "services") {
      setOperationsView("services");
    }

    resetOperationsDeskForms();
    if (options.preserveResult !== true) {
      clearOperationsDeskResult();
    }
    state.operationsDesk.mode = mode;
    state.operationsDesk.doorMode = doorMode;
    state.operationsDesk.kidsAction = kidsAction;
    renderOperationsDeskUi();

    const service = await ensureOperationsDeskServiceSelection(options.serviceId);
    if (mode === "door") {
      fillOperationsDeskDoorFields({
        memberRef: options.memberRef,
        notes: options.notes,
        visitor: options.visitor || null,
      });
    } else if (mode === "registration") {
      fillOperationsDeskRegistrationFields(options.member || {});
    } else if (mode === "event") {
      if (el.operationsDeskEventTicketTokenInput && Object.prototype.hasOwnProperty.call(options, "ticketToken")) {
        el.operationsDeskEventTicketTokenInput.value = String(options.ticketToken || "").trim();
      }
      if (el.operationsDeskEventRegistrationIdInput && Object.prototype.hasOwnProperty.call(options, "registrationId")) {
        el.operationsDeskEventRegistrationIdInput.value = String(options.registrationId || "").trim();
      }
      if (el.operationsDeskEventRegistrationKindSelect && Object.prototype.hasOwnProperty.call(options, "registrationKind")) {
        el.operationsDeskEventRegistrationKindSelect.value = String(options.registrationKind || "").trim().toUpperCase();
      }
      if (options.eventId) state.operationsDesk.eventId = String(options.eventId || "").trim();
      await loadOperationsDeskEvents();
    } else if (mode === "kids") {
      if (options.source) state.operationsDesk.kidsRosterSource = String(options.source || "").trim().toUpperCase();
      if (Object.prototype.hasOwnProperty.call(options, "parentRef")) {
        state.operationsDesk.kidsRosterParentRef = String(options.parentRef || "").trim();
      }
      if (options.childRow) {
        const childRow = options.childRow;
        const rowKey = String(childRow?.selectionKey || childRow?.id || "").trim();
        const sourceName = String(childRow?.source || "").trim().toUpperCase() || "HOUSEHOLD";
        state.operationsDesk.kidsRosterSource = sourceName;
        state.operationsDesk.kidsSelectedChildKey = rowKey;
        state.operationsDesk.kidsRosterParentRef = String(childRow?.parentMemberId || childRow?.parentPhone || childRow?.parentEmail || "").trim();
        await loadOperationsDeskKidsRoster({
          parentRef: state.operationsDesk.kidsRosterParentRef,
          includeAll: sourceName === "WALK_IN" || !state.operationsDesk.kidsRosterParentRef,
          source: sourceName === "WALK_IN" ? "WALK_IN" : state.operationsDesk.kidsRosterSource,
          selectedChildKey: rowKey,
        });
        if (sourceName === "WALK_IN") {
          fillOperationsDeskKidsWalkInFields(childRow);
        }
      } else {
        await loadOperationsDeskKidsRoster({
          parentRef: state.operationsDesk.kidsRosterParentRef,
          source: state.operationsDesk.kidsRosterSource,
        });
      }
      await loadOperationsDeskKidsCheckIns(service?.id);
      if (options.checkInId) {
        state.operationsDesk.kidsSelectedCheckInId = String(options.checkInId || "").trim();
        renderOperationsDeskKidsPickupOptions();
      }
    }

    await loadOperationsDeskLiveData(service?.id);
    renderOperationsDeskUi();
    focusOperationsDesk(mode);
  }

  async function submitOperationsDeskDoorMember(event) {
    event.preventDefault();
    const memberRef = String(el.operationsDeskMemberRefInput?.value || "").trim();
    const notes = String(el.operationsDeskDoorMemberNotesInput?.value || "").trim();
    const service = await ensureOperationsDeskServiceSelection();
    if (!service?.id) {
      toast("Add and publish a service first.", "error");
      return;
    }
    if (!memberRef) {
      toast("Phone, email, or member ID is required.", "error");
      return;
    }

    const submitter = event.submitter || null;
    setBusy(submitter, true, "Checking in...", "Check in member");
    try {
      const body = {
        serviceId: service.id,
        memberRef,
      };
      if (notes) body.notes = notes;
      const data = await apiRequest("/api/admin/church-life/check-ins/usher", { method: "POST", body });
      state.operationsDesk.doorMode = "member";
      setOperationsDeskResult({
        tone: data?.idempotent ? "info" : "success",
        title: data?.idempotent ? "Member already checked in" : "Member checked in",
        message: `${String(data?.checkIn?.memberName || memberRef).trim() || "Member"} is ready for ${service.serviceName || "this service"}.`,
        context: operationsDeskServiceLabel(service),
        pills: data?.idempotent ? [{ tone: "info", label: "Idempotent" }] : [],
      });
      state.operationsServiceRows = [];
      await loadOperationsWorkspace({ view: "services" });
    } finally {
      setBusy(submitter, false, "Checking in...", "Check in member");
    }
  }

  async function submitOperationsDeskDoorVisitor(event) {
    event.preventDefault();
    const service = await ensureOperationsDeskServiceSelection();
    if (!service?.id) {
      toast("Add and publish a service first.", "error");
      return;
    }

    const visitorName = String(el.operationsDeskVisitorNameInput?.value || "").trim();
    if (!visitorName) {
      toast("Visitor name is required.", "error");
      return;
    }

    const submitter = event.submitter || null;
    setBusy(submitter, true, "Checking in...", "Check in visitor");
    try {
      const body = {
        serviceId: service.id,
        checkInSubject: "VISITOR",
        visitorName,
      };
      const visitorPhone = String(el.operationsDeskVisitorPhoneInput?.value || "").trim();
      const visitorEmail = String(el.operationsDeskVisitorEmailInput?.value || "").trim();
      const visitorDateOfBirth = String(el.operationsDeskVisitorDateOfBirthInput?.value || "").trim();
      const visitorAddress = String(el.operationsDeskVisitorAddressInput?.value || "").trim();
      const visitorCameWith = String(el.operationsDeskVisitorCameWithInput?.value || "").trim();
      const visitorHeardAbout = String(el.operationsDeskVisitorHeardAboutInput?.value || "").trim();
      const notes = String(el.operationsDeskVisitorNotesInput?.value || "").trim();
      if (visitorPhone) body.visitorPhone = visitorPhone;
      if (visitorEmail) body.visitorEmail = visitorEmail;
      if (visitorDateOfBirth) body.visitorDateOfBirth = visitorDateOfBirth;
      if (visitorAddress) body.visitorAddress = visitorAddress;
      if (visitorCameWith) body.visitorCameWith = visitorCameWith;
      if (visitorHeardAbout) body.visitorHeardAbout = visitorHeardAbout;
      if (notes) body.notes = notes;

      const data = await apiRequest("/api/admin/church-life/check-ins/usher", { method: "POST", body });
      const visitorLabel = String(data?.visitor?.name || visitorName).trim() || "Visitor";
      const pills = [];
      if (data?.idempotent) pills.push({ tone: "info", label: "Idempotent" });
      if (data?.matchedMember?.name) pills.push({ tone: "active", label: "Matched existing member" });
      setOperationsDeskResult({
        tone: data?.idempotent ? "info" : "success",
        title: data?.idempotent ? "Visitor already checked in" : "Visitor checked in",
        message: `${visitorLabel} is now in the Church Life arrival flow.`,
        context: operationsDeskServiceLabel(service),
        pills,
      });
      state.operationsServiceRows = [];
      await loadOperationsWorkspace({ view: "services" });
    } finally {
      setBusy(submitter, false, "Checking in...", "Check in visitor");
    }
  }

  async function submitOperationsDeskRegistration(event) {
    event.preventDefault();
    const fullName = String(el.operationsDeskRegisterFullNameInput?.value || "").trim();
    const phone = String(el.operationsDeskRegisterPhoneInput?.value || "").trim();
    const email = String(el.operationsDeskRegisterEmailInput?.value || "").trim();
    const dateOfBirth = String(el.operationsDeskRegisterDateOfBirthInput?.value || "").trim();
    const service = await ensureOperationsDeskServiceSelection();
    if (!fullName) {
      toast("Full name is required.", "error");
      return;
    }
    if (!phone && !email) {
      toast("Phone or email is required.", "error");
      return;
    }
    if (!dateOfBirth) {
      toast("Date of birth is required.", "error");
      return;
    }

    const submitter = event.submitter || null;
    setBusy(submitter, true, "Registering...", "Register member");
    try {
      const body = {
        fullName,
        dateOfBirth,
      };
      if (phone) body.phone = phone;
      if (email) body.email = email;
      const addressLine1 = String(el.operationsDeskRegisterAddressLine1Input?.value || "").trim();
      const suburb = String(el.operationsDeskRegisterSuburbInput?.value || "").trim();
      const city = String(el.operationsDeskRegisterCityInput?.value || "").trim();
      const province = String(el.operationsDeskRegisterProvinceInput?.value || "").trim();
      const postalCode = String(el.operationsDeskRegisterPostalCodeInput?.value || "").trim();
      const country = String(el.operationsDeskRegisterCountryInput?.value || "").trim();
      if (addressLine1) body.addressLine1 = addressLine1;
      if (suburb) body.suburb = suburb;
      if (city) body.city = city;
      if (province) body.province = province;
      if (postalCode) body.postalCode = postalCode;
      if (country) body.country = country;

      const data = await apiRequest("/api/admin/church-life/check-ins/register-member", { method: "POST", body });
      const member = data?.member || {};
      const memberRef = String(member?.phone || phone || member?.email || email || member?.memberId || "").trim();
      fillOperationsDeskDoorFields({ memberRef });
      let checkInData = null;
      if (service?.id && memberRef) {
        checkInData = await apiRequest("/api/admin/church-life/check-ins/usher", {
          method: "POST",
          body: {
            serviceId: service.id,
            memberRef,
          },
        });
      }
      setOperationsDeskResult({
        tone: checkInData?.idempotent ? "info" : "success",
        title: checkInData
          ? checkInData?.idempotent
            ? "Member already checked in"
            : data?.existing
              ? "Member refreshed and checked in"
              : "Member registered and checked in"
          : data?.existing
            ? "Member profile refreshed"
            : "Member registered",
        message: checkInData
          ? `${String(member?.fullName || fullName).trim() || "Member"} is ready for ${service?.serviceName || "this service"}.`
          : `${String(member?.fullName || fullName).trim() || "Member"} is ready for Church Life and app activation.`,
        context: checkInData
          ? operationsDeskServiceLabel(service)
          : memberRef
            ? "Door desk was prefilled with this member reference for the selected service."
            : "",
        pills: [
          data?.existing ? { tone: "active", label: "Existing member" } : { tone: "success", label: "New member" },
          ...(checkInData?.idempotent ? [{ tone: "info", label: "Idempotent" }] : []),
        ],
      });
      state.operationsServiceRows = [];
      await loadOperationsWorkspace({ view: "services" });
    } finally {
      setBusy(submitter, false, "Registering...", "Register member");
    }
  }

  async function submitOperationsDeskEvent(event) {
    event.preventDefault();
    const eventId = String(el.operationsDeskEventSelect?.value || state.operationsDesk?.eventId || "").trim();
    const ticketToken = String(el.operationsDeskEventTicketTokenInput?.value || "").trim();
    const registrationId = String(el.operationsDeskEventRegistrationIdInput?.value || "").trim();
    const registrationKind = String(el.operationsDeskEventRegistrationKindSelect?.value || "").trim().toUpperCase();
    if (!eventId) {
      toast("Select a published event first.", "error");
      return;
    }
    if (!ticketToken && !registrationId) {
      toast("Paste a ticket token or enter a registration ID.", "error");
      return;
    }

    const submitter = event.submitter || null;
    setBusy(submitter, true, "Checking in...", "Check in ticket");
    try {
      const body = {};
      if (ticketToken) body.ticketToken = ticketToken;
      if (registrationId) body.registrationId = registrationId;
      if (registrationKind) body.registrationKind = registrationKind;
      const data = await apiRequest(`/api/admin/church-life/events/${encodeURIComponent(eventId)}/check-in`, {
        method: "POST",
        body,
      });
      state.operationsDesk.eventId = String(data?.event?.id || eventId).trim();
      if (el.operationsDeskEventTicketTokenInput) el.operationsDeskEventTicketTokenInput.value = "";
      if (el.operationsDeskEventRegistrationIdInput) el.operationsDeskEventRegistrationIdInput.value = "";
      setOperationsDeskResult({
        tone: data?.idempotent ? "info" : "success",
        title: data?.idempotent ? "Ticket already checked in" : "Ticket checked in",
        message: `${String(data?.ticket?.holderName || data?.registration?.memberName || data?.registration?.fullName || "Attendee").trim() || "Attendee"} is confirmed for ${String(data?.event?.title || "this event").trim() || "this event"}.`,
        context: operationsDeskEventLabel(data?.event),
        pills: [{ tone: "active", label: labelizeToken(data?.registrationKind || "MEMBER") }],
      });
      await loadOperationsDeskEvents();
    } finally {
      setBusy(submitter, false, "Checking in...", "Check in ticket");
    }
  }

  function operationsDeskHouseholdChildCandidates(row) {
    const candidates = [
      String(row?.id || "").trim(),
      String(row?.selectionKey || "").trim(),
      ...(Array.isArray(row?.householdChildIds) ? row.householdChildIds.map((id) => String(id || "").trim()) : []),
    ].filter((id, index, list) => UUID_REGEX.test(id) && list.indexOf(id) === index);
    return candidates;
  }

  async function submitOperationsDeskKidsCheckIn(event) {
    event.preventDefault();
    const service = await ensureOperationsDeskServiceSelection();
    if (!service?.id) {
      toast("Add and publish a service first.", "error");
      return;
    }

    const selectedKey = String(el.operationsDeskKidsChildSelect?.value || "").trim();
    state.operationsDesk.kidsSelectedChildKey = selectedKey;
    const selectedChild = currentOperationsDeskChildRow();
    const source = String(selectedChild?.source || "").trim().toUpperCase();
    const householdChildCandidates = source === "HOUSEHOLD" ? operationsDeskHouseholdChildCandidates(selectedChild) : [];
    const householdChildId = householdChildCandidates[0] || "";
    const childName =
      String(el.operationsDeskKidsChildNameInput?.value || "").trim() ||
      (!householdChildId ? String(selectedChild?.childName || selectedChild?.childMemberName || "").trim() : "");
    const parentName =
      String(el.operationsDeskKidsParentNameInput?.value || "").trim() ||
      (!householdChildId ? String(selectedChild?.parentMemberName || selectedChild?.parentName || "").trim() : "");
    const parentPhone =
      String(el.operationsDeskKidsParentPhoneInput?.value || "").trim() ||
      (!householdChildId ? String(selectedChild?.parentPhone || "").trim() : "");
    const parentEmail =
      String(el.operationsDeskKidsParentEmailInput?.value || "").trim() ||
      (!householdChildId ? String(selectedChild?.parentEmail || "").trim() : "");
    const checkInMethod = String(el.operationsDeskKidsCheckInMethodSelect?.value || "TEACHER").trim().toUpperCase();
    const checkInNotes = String(el.operationsDeskKidsCheckInNotesInput?.value || "").trim();

    if (!householdChildId && !childName) {
      toast("Select a saved child or enter a walk-in child name.", "error");
      return;
    }

    const submitter = event.submitter || null;
    setBusy(submitter, true, "Checking in...", "Check in child");
    try {
      const body = {
        serviceId: service.id,
        checkInMethod,
      };
      if (householdChildId) body.householdChildId = householdChildId;
      if (householdChildCandidates.length) body.householdChildIds = householdChildCandidates;
      if (!householdChildId && childName) body.childName = childName;
      if (!householdChildId && parentName) body.parentName = parentName;
      if (!householdChildId && parentPhone) body.parentPhone = parentPhone;
      if (!householdChildId && parentEmail) body.parentEmail = parentEmail;
      if (checkInNotes) body.checkInNotes = checkInNotes;

      const data = await apiRequest("/api/admin/church-life/children-check-ins", { method: "POST", body });
      setOperationsDeskResult({
        tone: "success",
        title: "Child checked in",
        message: `${String(data?.checkIn?.childName || childName || "Child").trim() || "Child"} is now checked in for ${service.serviceName || "this service"}.`,
        context: operationsDeskServiceLabel(service),
        pills: [{ tone: "active", label: labelizeToken(data?.checkIn?.checkInMethod || checkInMethod) }],
      });
      if (!householdChildId) {
        fillOperationsDeskKidsWalkInFields({});
      }
      if (el.operationsDeskKidsCheckInNotesInput) el.operationsDeskKidsCheckInNotesInput.value = "";
      state.operationsServiceRows = [];
      await loadOperationsWorkspace({ view: "services" });
      await loadOperationsDeskKidsCheckIns(service.id);
      await loadOperationsDeskKidsRoster({
        parentRef: state.operationsDesk.kidsRosterParentRef,
        source: state.operationsDesk.kidsRosterSource,
        selectedChildKey: householdChildId ? selectedKey : "",
      });
    } finally {
      setBusy(submitter, false, "Checking in...", "Check in child");
    }
  }

  async function submitOperationsDeskKidsPickup(event) {
    event.preventDefault();
    const service = await ensureOperationsDeskServiceSelection();
    const checkInId = String(el.operationsDeskKidsPickupSelect?.value || state.operationsDesk?.kidsSelectedCheckInId || "").trim();
    const checkoutMethod = String(el.operationsDeskKidsCheckoutMethodSelect?.value || "PARENT").trim().toUpperCase();
    const checkoutNotes = String(el.operationsDeskKidsCheckoutNotesInput?.value || "").trim();
    if (!checkInId) {
      toast("Select an open child check-in first.", "error");
      return;
    }

    const selectedCheckIn = currentOperationsDeskChildCheckInRow() || findOperationsChildrenCheckInRow(checkInId);
    const submitter = event.submitter || null;
    setBusy(submitter, true, "Recording...", "Record pickup");
    try {
      const body = { checkoutMethod };
      if (checkoutNotes) body.checkoutNotes = checkoutNotes;
      const data = await apiRequest(
        `/api/admin/church-life/children-check-ins/${encodeURIComponent(checkInId)}/pickup`,
        { method: "POST", body }
      );
      setOperationsDeskResult({
        tone: "success",
        title: "Child pickup recorded",
        message: `${String(data?.checkIn?.childName || selectedCheckIn?.childName || "Child").trim() || "Child"} has been checked out.`,
        context: service?.id ? operationsDeskServiceLabel(service) : "",
        pills: [{ tone: "active", label: labelizeToken(data?.checkIn?.checkoutMethod || checkoutMethod) }],
      });
      if (el.operationsDeskKidsCheckoutNotesInput) el.operationsDeskKidsCheckoutNotesInput.value = "";
      state.operationsServiceRows = [];
      await loadOperationsWorkspace({ view: "services" });
      await loadOperationsDeskKidsCheckIns(service?.id);
    } finally {
      setBusy(submitter, false, "Recording...", "Record pickup");
    }
  }

  async function loadOperationsWorkspace({ view = state.operationsView } = {}) {
    const currentView = normalizeChurchLifeView(view);
    state.operationsView = currentView;
    syncCommunicationsEntryForView(currentView);
    syncChurchLifeViewUi();
    setOperationsShellMeta(currentView);

    if (currentView === "overview") {
      if (el.operationsMeta) {
        el.operationsMeta.textContent = isCommunicationsTab() ? "Loading Comms workspace..." : "Loading Church Life overview...";
      }
      if (el.operationsTrendChart) {
        el.operationsTrendChart.className = "empty-state";
        el.operationsTrendChart.textContent = "Loading attendance history...";
      }
      renderSkeletonRows(el.operationsTrendBody, 4, 6);
      renderSkeletonRows(el.operationsQueueBody, 3, 6);

      const [overviewData, followupsData, attendanceData, servicesData, groupsData, prayerData] = await Promise.all([
        safeWorkspaceRequest(() => apiRequest("/api/admin/operations/overview"), {
          attention: {},
          snapshot: {},
          trend: { weeks: [], retention4w: 0 },
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/followups" + buildQuery({ limit: 200 })), {
          followups: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/operations/attendance" + buildQuery({ limit: 6 })), {
          rows: [],
          summary: {},
          meta: {},
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/services" + buildQuery({ limit: 12 })), {
          services: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/groups" + buildQuery({ limit: 40 })), {
          groups: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/prayer-requests" + buildQuery({ limit: 40 })), {
          prayerRequests: [],
        }),
      ]);

      renderOperationsOverview(overviewData, followupsData, attendanceData, servicesData, groupsData, prayerData);
      return;
    }

    if (currentView === "attendance") {
      if (el.operationsAttendanceMeta) el.operationsAttendanceMeta.textContent = "Loading attendance tracker...";
      if (el.operationsAttendanceTrendChart) {
        el.operationsAttendanceTrendChart.className = "operations-attendance-chart-placeholder";
        el.operationsAttendanceTrendChart.textContent = "Loading attendance history...";
      }
      renderSkeletonRows(el.operationsAttendanceHistoryBody, 9, 6);

      const [attendanceData, servicesData] = await Promise.all([
        safeWorkspaceRequest(() => apiRequest("/api/admin/operations/attendance" + buildQuery({ limit: 24 })), {
          rows: [],
          summary: {},
          meta: {},
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/services" + buildQuery({ limit: 40 })), {
          services: [],
        }),
      ]);
      renderOperationsAttendance(attendanceData, servicesData);
      return;
    }

    if (currentView === "insights") {
      if (el.operationsInsightsMeta) el.operationsInsightsMeta.textContent = "Loading growth insights...";
      renderSkeletonRows(el.operationsInsightsTrendBody, 5, 6);
      renderSkeletonRows(el.operationsInsightsRiskBody, 4, 6);

      const [insightsData, attendanceData] = await Promise.all([
        safeWorkspaceRequest(() => apiRequest("/api/admin/operations/insights" + buildQuery({ weeks: 8, serviceLimit: 20 })), {
          overview: {},
          weeklyTrend: [],
          atRiskMembers: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/operations/attendance" + buildQuery({ limit: 24 })), {
          rows: [],
          summary: {},
          meta: {},
        }),
      ]);
      renderOperationsInsights(insightsData, attendanceData);
      return;
    }

    if (currentView === "services") {
      if (el.operationsServicesMeta) el.operationsServicesMeta.textContent = "Loading services...";
      renderSkeletonRows(el.operationsServicesBody, 4, 5);

      const servicesData = await safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/services" + buildQuery({ limit: 40 })), {
        services: [],
      });
      renderOperationsServices(servicesData);
      return;
    }

    if (currentView === "followups") {
      if (el.operationsFollowupsMeta) {
        el.operationsFollowupsMeta.textContent = isCommunicationsTab() ? "Loading follow-up workspace..." : "Loading follow-ups...";
      }
      renderSkeletonRows(el.operationsFollowupsBody, 5, 6);
      renderSkeletonRows(el.operationsAutoFollowupsBody, 4, 6);

      const baseRequests = [
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/followups" + buildQuery({ limit: 200 })), {
          followups: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/auto-followups/preview" + buildQuery({ sampleLimit: 24 })), {
          firstTimeVisitors: [],
          missedThreeWeeks: [],
          atRiskPredicted: [],
          meta: {},
        }),
      ];
      const [followupsData, autoPreviewData] = await Promise.all(baseRequests);
      state.operationsFollowupsData = followupsData;
      state.operationsAutoFollowupsPreview = autoPreviewData;
      renderOperationsFollowups(followupsData, autoPreviewData);
      return;
    }

    if (currentView === "groups") {
      if (el.operationsGroupsMeta) {
        el.operationsGroupsMeta.textContent = "Loading groups...";
      }
      renderSkeletonRows(el.operationsGroupsBody, 5, 5);
      renderSkeletonRows(el.operationsGroupMembersBody, 4, 4);
      renderSkeletonRows(el.operationsGroupMeetingsBody, 4, 4);

      const groupsData = await safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/groups" + buildQuery({ limit: 40 })), {
        groups: [],
      });
      const groups = Array.isArray(groupsData?.groups) ? groupsData.groups : [];
      if (!state.operationsGroupId || !groups.some((row) => String(row?.id || "") === String(state.operationsGroupId || ""))) {
        state.operationsGroupId = String(groups[0]?.id || "").trim();
      }
      let membersData = { members: [] };
      let meetingsData = { meetings: [] };
      if (state.operationsGroupId) {
        [membersData, meetingsData] = await Promise.all([
          safeWorkspaceRequest(
            () => apiRequest(`/api/admin/church-life/groups/${encodeURIComponent(state.operationsGroupId)}/members`),
            { members: [] }
          ),
          safeWorkspaceRequest(
            () => apiRequest(`/api/admin/church-life/groups/${encodeURIComponent(state.operationsGroupId)}/meetings` + buildQuery({ limit: 12 })),
            { meetings: [] }
          ),
        ]);
      }
      renderOperationsGroups(groupsData, membersData, meetingsData);
      return;
    }

    if (currentView === "prayer") {
      if (el.operationsPrayerMeta) el.operationsPrayerMeta.textContent = "Loading prayer inbox...";
      renderSkeletonRows(el.operationsPrayerBody, 4, 6);

      const prayerData = await safeWorkspaceRequest(
        () => apiRequest("/api/admin/church-life/prayer-requests" + buildQuery({ limit: 40 })),
        { prayerRequests: [] }
      );
      renderOperationsPrayer(prayerData);
      return;
    }

    if (currentView === "apologies") {
      if (el.operationsApologiesMeta) el.operationsApologiesMeta.textContent = "Loading apologies...";
      renderSkeletonRows(el.operationsApologiesBody, 4, 5);

      const apologiesData = await safeWorkspaceRequest(
        () => apiRequest("/api/admin/church-life/apologies" + buildQuery({ limit: 80 })),
        { apologies: [] }
      );
      renderOperationsApologies(apologiesData);
      return;
    }

    if (currentView === "events") {
      if (el.operationsEventsMeta) el.operationsEventsMeta.textContent = "Loading church events...";
      renderSkeletonRows(el.operationsEventsBody, 6, 6);
      await loadOperationsEvents();
      return;
    }

    if (currentView === "broadcasts") {
      if (el.operationsBroadcastsMeta) {
        el.operationsBroadcastsMeta.textContent = isCommunicationsTab()
          ? "Loading broadcasts, audiences, and templates..."
          : "Loading broadcasts...";
      }
      renderSkeletonRows(el.operationsBroadcastsBody, 4, 6);
      renderSkeletonRows(el.operationsBroadcastAudiencesBody, 3, 5);
      renderSkeletonRows(el.operationsBroadcastTemplatesBody, 3, 5);

      const [broadcastsData, audiencesData, templatesData] = await Promise.all([
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/broadcasts" + buildQuery({ limit: 20 })), {
          broadcasts: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/broadcast-audiences" + buildQuery({ limit: 20 })), {
          audiences: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/broadcast-templates" + buildQuery({ limit: 20 })), {
          templates: [],
        }),
      ]);
      renderOperationsBroadcasts(broadcastsData, audiencesData, templatesData);
      return;
    }

    if (currentView === "volunteers") {
      if (el.operationsVolunteersMeta) el.operationsVolunteersMeta.textContent = "Loading volunteer governance...";
      renderSkeletonRows(el.operationsVolunteersBody, 3, 5);
      renderSkeletonRows(el.operationsVolunteerScheduleBody, 4, 5);
      renderSkeletonRows(el.operationsVolunteerMinistriesBody, 4, 5);
      renderSkeletonRows(el.operationsVolunteerRolesBody, 4, 5);
      renderSkeletonRows(el.operationsVolunteerReviewsBody, 4, 5);
      renderSkeletonRows(el.operationsVolunteerAuditBody, 3, 5);

      const [volunteerData, schedulesData, ministriesData, rolesData, reviewsData, auditData] = await Promise.all([
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/volunteer-terms/attention" + buildQuery({ days: 30 })), {
          summary: {},
          overloadMembers: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/schedules" + buildQuery({ limit: 20 })), {
          schedules: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/ministries" + buildQuery({ limit: 20 })), {
          ministries: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/ministry-roles" + buildQuery({ limit: 20 })), {
          ministryRoles: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/volunteer-terms/reviews-due" + buildQuery({ days: 45, limit: 20 })), {
          volunteerTerms: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/audit-logs" + buildQuery({ limit: 12 })), {
          logs: [],
        }),
      ]);

      renderOperationsVolunteers(volunteerData, schedulesData, ministriesData, rolesData, reviewsData, auditData);
      renderOperationsSchedules(schedulesData);
      return;
    }

    if (currentView === "children") {
      if (el.operationsChildrenMeta) el.operationsChildrenMeta.textContent = "Loading children workspace...";
      if (el.operationsChildrenListMeta) el.operationsChildrenListMeta.textContent = "Loading child records...";
      renderSkeletonRows(el.operationsChildrenBody, 5, 5);
      renderSkeletonRows(el.operationsChildrenCheckinsBody, 5, 6);

      const [childrenData, checkinsData] = await Promise.all([
        loadAdminChildrenHouseholdData({ includeAll: true, limit: 120 }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/children-check-ins" + buildQuery({ status: "all", limit: 80 })), {
          checkIns: [],
          summary: {},
          service: null,
        }),
      ]);
      renderOperationsChildren(childrenData, checkinsData);
      return;
    }
  }

  async function createFollowupFromPrompt() {
    const title = await promptAction({
      title: "New follow-up",
      body: "Start with the follow-up title.",
      label: "Title",
      placeholder: "First-time visitor welcome call",
      okLabel: "Next",
    });
    if (title === null) return;
    const memberRef = await promptAction({
      title: "Member Ref",
      body: "Enter a member ID/phone/email if this follow-up is for an existing member, or leave blank for a visitor.",
      label: "Member ref",
      placeholder: "Optional",
      okLabel: "Next",
    });
    if (memberRef === null) return;

    let visitorName = "";
    if (!String(memberRef || "").trim()) {
      const visitor = await promptAction({
        title: "Visitor Name",
        body: "A visitor name is required when there is no member ref.",
        label: "Visitor name",
        placeholder: "Guest name",
        okLabel: "Next",
      });
      if (visitor === null) return;
      visitorName = String(visitor || "").trim();
      if (!visitorName) {
        toast("Visitor name is required if no member ref is supplied.", "error");
        return;
      }
    }

    const dueDate = await promptAction({
      title: "Due Date",
      body: "Optional. Use YYYY-MM-DD or YYYY-MM-DD HH:MM.",
      label: "Due date",
      placeholder: "2026-03-20",
      okLabel: "Create follow-up",
    });
    if (dueDate === null) return;
    const dueAt = parsePromptDateToIsoDateTime(dueDate);
    if (dueDate && dueAt === "") {
      toast("Due date must be YYYY-MM-DD or YYYY-MM-DD HH:MM.", "error");
      return;
    }

    const data = await apiRequest("/api/admin/church-life/followups", {
      method: "POST",
      body: {
        title: String(title || "").trim(),
        followupType: "CARE",
        memberRef: String(memberRef || "").trim() || null,
        visitorName: visitorName || null,
        dueAt: dueAt || null,
      },
    });
    state.operationsFollowupPinnedRecord = data?.followup || null;
    state.operationsFollowupSelectedId = String(data?.followup?.id || "").trim();
    if (el.operationsFollowupsAdvancedDetails) {
      el.operationsFollowupsAdvancedDetails.open = true;
    }
    toast("Follow-up created.", "success");
    await loadOperationsWorkspace({ view: "followups" });
  }

  function openOperationsFollowupCreateTools() {
    if (el.operationsFollowupsAdvancedDetails) {
      el.operationsFollowupsAdvancedDetails.open = true;
    }
    window.setTimeout(() => el.operationsFollowupCreateTitleInput?.focus(), 20);
  }

  function resetOperationsFollowupCreateForm() {
    if (el.operationsFollowupCreateForm) el.operationsFollowupCreateForm.reset();
  }

  async function submitOperationsFollowupCreateForm(event) {
    event?.preventDefault?.();
    const title = String(el.operationsFollowupCreateTitleInput?.value || "").trim();
    const memberRef = String(el.operationsFollowupCreateMemberRefInput?.value || "").trim();
    const visitorName = String(el.operationsFollowupCreateVisitorNameInput?.value || "").trim();
    const dueInput = String(el.operationsFollowupCreateDueAtInput?.value || "").trim();
    const details = String(el.operationsFollowupCreateDetailsInput?.value || "").trim();

    if (!title) {
      toast("Case title is required.", "error");
      el.operationsFollowupCreateTitleInput?.focus();
      return;
    }
    if (!memberRef && !visitorName) {
      toast("Add a member ref or visitor name.", "error");
      el.operationsFollowupCreateMemberRefInput?.focus();
      return;
    }

    const dueAt = parsePromptDateToIsoDateTime(dueInput);
    if (dueInput && dueAt === "") {
      toast("Due date must be valid.", "error");
      el.operationsFollowupCreateDueAtInput?.focus();
      return;
    }

    const submitter = event?.submitter || el.operationsFollowupCreateSubmitBtn || null;
    try {
      setBusy(submitter, true, "Creating...", "Create case");
      const data = await apiRequest("/api/admin/church-life/followups", {
        method: "POST",
        body: {
          title,
          followupType: "CARE",
          memberRef: memberRef || null,
          visitorName: memberRef ? null : visitorName || null,
          dueAt: dueAt || null,
          details: details || null,
        },
      });
      state.operationsFollowupLastClosedRecord = null;
      state.operationsFollowupPinnedRecord = data?.followup || null;
      state.operationsFollowupSelectedId = String(data?.followup?.id || "").trim();
      state.operationsFollowupPage = 1;
      resetOperationsFollowupCreateForm();
      if (el.operationsFollowupsAdvancedDetails) {
        el.operationsFollowupsAdvancedDetails.open = true;
      }
      toast("Care case created.", "success");
      await loadOperationsWorkspace({ view: "followups" });
    } finally {
      setBusy(submitter, false, "Creating...", "Create case");
    }
  }

  async function runAutoFollowups() {
    const confirmed = await confirmAction({
      title: "Run auto follow-ups",
      body: "This will open follow-ups for first-time visitors, members who missed 3 weeks, and predicted at-risk members.",
      okLabel: "Run now",
    });
    if (!confirmed) return;

    await apiRequest("/api/admin/church-life/auto-followups/run", {
      method: "POST",
      body: { limitPerRule: 100 },
    });
    toast("Auto follow-ups generated.", "success");
    await loadOperationsWorkspace({ view: "followups" });
  }

  function populateBroadcastLibraryOptions() {
    const audiences = Array.isArray(state.operationsBroadcastAudienceRows) ? state.operationsBroadcastAudienceRows : [];
    const templates = Array.isArray(state.operationsBroadcastTemplateRows) ? state.operationsBroadcastTemplateRows : [];
    if (el.communicationsBroadcastAudienceSelect) {
      const current = String(el.communicationsBroadcastAudienceSelect.value || "");
      el.communicationsBroadcastAudienceSelect.innerHTML = '<option value="">No saved audience</option>';
      audiences.forEach((row) => {
        const option = document.createElement("option");
        option.value = row.id || "";
        option.textContent = row.name || "Audience";
        option.dataset.segmentKey = row.segmentKey || "ALL_MEMBERS";
        option.dataset.segmentTag = row.segmentTag || "";
        el.communicationsBroadcastAudienceSelect.appendChild(option);
      });
      el.communicationsBroadcastAudienceSelect.value = audiences.some((row) => row.id === current) ? current : "";
    }
    if (el.communicationsBroadcastTemplateSelect) {
      const current = String(el.communicationsBroadcastTemplateSelect.value || "");
      el.communicationsBroadcastTemplateSelect.innerHTML = '<option value="">No template</option>';
      templates.forEach((row) => {
        const option = document.createElement("option");
        option.value = row.id || "";
        option.textContent = row.name || row.title || "Template";
        option.dataset.title = row.title || "";
        option.dataset.body = row.body || "";
        option.dataset.segmentKey = row.defaultSegmentKey || "ALL_MEMBERS";
        option.dataset.segmentTag = row.defaultSegmentTag || "";
        el.communicationsBroadcastTemplateSelect.appendChild(option);
      });
      el.communicationsBroadcastTemplateSelect.value = templates.some((row) => row.id === current) ? current : "";
    }
  }

  function syncBroadcastTagVisibility() {
    const useTag = String(el.communicationsBroadcastSegmentKeySelect?.value || "").trim().toUpperCase() === "TAG";
    if (el.communicationsBroadcastSegmentTagInput) {
      el.communicationsBroadcastSegmentTagInput.required = useTag;
      el.communicationsBroadcastSegmentTagInput.disabled = !useTag;
      if (!useTag) el.communicationsBroadcastSegmentTagInput.value = "";
    }
  }

  function syncAudienceTagVisibility() {
    const useTag = String(el.communicationsAudienceSegmentKeySelect?.value || "").trim().toUpperCase() === "TAG";
    if (el.communicationsAudienceSegmentTagInput) {
      el.communicationsAudienceSegmentTagInput.required = useTag;
      el.communicationsAudienceSegmentTagInput.disabled = !useTag;
      if (!useTag) el.communicationsAudienceSegmentTagInput.value = "";
    }
  }

  function syncTemplateTagVisibility() {
    const useTag = String(el.communicationsTemplateSegmentKeySelect?.value || "").trim().toUpperCase() === "TAG";
    if (el.communicationsTemplateSegmentTagInput) {
      el.communicationsTemplateSegmentTagInput.required = useTag;
      el.communicationsTemplateSegmentTagInput.disabled = !useTag;
      if (!useTag) el.communicationsTemplateSegmentTagInput.value = "";
    }
  }

  function closeBroadcastComposer() {
    if (el.communicationsBroadcastDialog?.open) {
      el.communicationsBroadcastDialog.close("cancel");
    }
  }

  function closeAudienceComposer() {
    if (el.communicationsAudienceDialog?.open) {
      el.communicationsAudienceDialog.close("cancel");
    }
  }

  function closeTemplateComposer() {
    if (el.communicationsTemplateDialog?.open) {
      el.communicationsTemplateDialog.close("cancel");
    }
  }

  async function openBroadcastComposer() {
    if (!el.communicationsBroadcastDialog || typeof el.communicationsBroadcastDialog.showModal !== "function") {
      throw new Error("Broadcast composer is not available in this browser.");
    }
    const [audiencesData, templatesData] = await Promise.all([
      safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/broadcast-audiences" + buildQuery({ limit: 100 })), { audiences: [] }),
      safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/broadcast-templates" + buildQuery({ limit: 100 })), { templates: [] }),
    ]);
    state.operationsBroadcastAudienceRows = Array.isArray(audiencesData?.audiences) ? audiencesData.audiences : [];
    state.operationsBroadcastTemplateRows = Array.isArray(templatesData?.templates) ? templatesData.templates : [];
    populateBroadcastLibraryOptions();
    if (el.communicationsBroadcastForm) el.communicationsBroadcastForm.reset();
    if (el.communicationsBroadcastSegmentKeySelect) el.communicationsBroadcastSegmentKeySelect.value = "ALL_MEMBERS";
    syncBroadcastTagVisibility();
    el.communicationsBroadcastDialog.showModal();
  }

  async function submitBroadcastComposer(event) {
    event?.preventDefault?.();
    const title = String(el.communicationsBroadcastTitleInput?.value || "").trim();
    const body = String(el.communicationsBroadcastBodyInput?.value || "").trim();
    const templateId = String(el.communicationsBroadcastTemplateSelect?.value || "").trim();
    const audienceId = String(el.communicationsBroadcastAudienceSelect?.value || "").trim();
    const segmentKey = String(el.communicationsBroadcastSegmentKeySelect?.value || "ALL_MEMBERS").trim().toUpperCase();
    const segmentTag = String(el.communicationsBroadcastSegmentTagInput?.value || "").trim();
    if (!title || !body) {
      toast("Broadcast title and message are required.", "error");
      return;
    }
    if (segmentKey === "TAG" && !segmentTag && !audienceId) {
      toast("Segment tag is required when using the TAG audience.", "error");
      return;
    }

    setBusy(el.communicationsBroadcastSubmitBtn, true, "Sending...", "Send broadcast");
    try {
      await apiRequest("/api/admin/church-life/broadcasts", {
        method: "POST",
        body: {
          title,
          body,
          templateId: templateId || undefined,
          audienceId: audienceId || undefined,
          segmentKey,
          segmentTag: segmentKey === "TAG" ? segmentTag : undefined,
        },
      });
      closeBroadcastComposer();
      toast("Broadcast sent.", "success");
      await loadOperationsWorkspace({ view: "broadcasts" });
    } finally {
      setBusy(el.communicationsBroadcastSubmitBtn, false, "Sending...", "Send broadcast");
    }
  }

  async function openAudienceComposer() {
    if (!el.communicationsAudienceDialog || typeof el.communicationsAudienceDialog.showModal !== "function") {
      throw new Error("Audience form is not available in this browser.");
    }
    if (el.communicationsAudienceForm) el.communicationsAudienceForm.reset();
    if (el.communicationsAudienceSegmentKeySelect) el.communicationsAudienceSegmentKeySelect.value = "ALL_MEMBERS";
    syncAudienceTagVisibility();
    el.communicationsAudienceDialog.showModal();
  }

  async function submitAudienceComposer(event) {
    event?.preventDefault?.();
    const name = String(el.communicationsAudienceNameInput?.value || "").trim();
    const description = String(el.communicationsAudienceDescriptionInput?.value || "").trim();
    const segmentKey = String(el.communicationsAudienceSegmentKeySelect?.value || "ALL_MEMBERS").trim().toUpperCase();
    const segmentTag = String(el.communicationsAudienceSegmentTagInput?.value || "").trim();
    if (!name) {
      toast("Audience name is required.", "error");
      return;
    }
    if (segmentKey === "TAG" && !segmentTag) {
      toast("Segment tag is required when using the TAG audience.", "error");
      return;
    }
    setBusy(el.communicationsAudienceSubmitBtn, true, "Saving...", "Save audience");
    try {
      await apiRequest("/api/admin/church-life/broadcast-audiences", {
        method: "POST",
        body: {
          name,
          description: description || undefined,
          segmentKey,
          segmentTag: segmentKey === "TAG" ? segmentTag : undefined,
        },
      });
      closeAudienceComposer();
      toast("Audience saved.", "success");
      await loadOperationsWorkspace({ view: "broadcasts" });
      scrollToOperationsSection("communicationsMessagingCard");
    } finally {
      setBusy(el.communicationsAudienceSubmitBtn, false, "Saving...", "Save audience");
    }
  }

  async function openTemplateComposer() {
    if (!el.communicationsTemplateDialog || typeof el.communicationsTemplateDialog.showModal !== "function") {
      throw new Error("Template form is not available in this browser.");
    }
    if (el.communicationsTemplateForm) el.communicationsTemplateForm.reset();
    if (el.communicationsTemplateSegmentKeySelect) el.communicationsTemplateSegmentKeySelect.value = "ALL_MEMBERS";
    syncTemplateTagVisibility();
    el.communicationsTemplateDialog.showModal();
  }

  async function submitTemplateComposer(event) {
    event?.preventDefault?.();
    const name = String(el.communicationsTemplateNameInput?.value || "").trim();
    const title = String(el.communicationsTemplateTitleInput?.value || "").trim();
    const body = String(el.communicationsTemplateBodyInput?.value || "").trim();
    const defaultSegmentKey = String(el.communicationsTemplateSegmentKeySelect?.value || "ALL_MEMBERS").trim().toUpperCase();
    const defaultSegmentTag = String(el.communicationsTemplateSegmentTagInput?.value || "").trim();
    if (!name || !title || !body) {
      toast("Template name, title, and message are required.", "error");
      return;
    }
    if (defaultSegmentKey === "TAG" && !defaultSegmentTag) {
      toast("Segment tag is required when using the TAG audience.", "error");
      return;
    }
    setBusy(el.communicationsTemplateSubmitBtn, true, "Saving...", "Save template");
    try {
      await apiRequest("/api/admin/church-life/broadcast-templates", {
        method: "POST",
        body: {
          name,
          title,
          body,
          defaultSegmentKey,
          defaultSegmentTag: defaultSegmentKey === "TAG" ? defaultSegmentTag : undefined,
        },
      });
      closeTemplateComposer();
      toast("Template saved.", "success");
      await loadOperationsWorkspace({ view: "broadcasts" });
      scrollToOperationsSection("communicationsMessagingCard");
    } finally {
      setBusy(el.communicationsTemplateSubmitBtn, false, "Saving...", "Save template");
    }
  }

  async function promptBroadcastSegment({ title, body, defaultValue = "ALL_MEMBERS" } = {}) {
    const typed = await promptAction({
      title: title || "Audience segment",
      body:
        body ||
        "Use ALL_MEMBERS, FIRST_TIME_VISITORS, MISSED_3_WEEKS, AT_RISK_PREDICTED_HIGH, NEW_MEMBERS_30D, CHILDREN, YOUTH, ADULTS, SENIORS, WOMEN, or TAG.",
      label: "Segment key",
      placeholder: "ALL_MEMBERS",
      value: defaultValue,
      okLabel: "Continue",
    });
    if (typed === null) return null;
    const segmentKey = String(typed || "")
      .trim()
      .toUpperCase() || "ALL_MEMBERS";
    let segmentTag = "";
    if (segmentKey === "TAG") {
      const tag = await promptAction({
        title: "Tag audience",
        body: "Enter the exact tag you want this audience or template to target.",
        label: "Tag",
        placeholder: "visitors",
        okLabel: "Save",
      });
      if (tag === null) return null;
      segmentTag = String(tag || "").trim();
      if (!segmentTag) {
        toast("Tag is required when using the TAG segment.", "error");
        return null;
      }
    }
    return { segmentKey, segmentTag };
  }

  async function createBroadcastAudienceFromPrompt() {
    const name = await promptAction({
      title: "New audience",
      body: "Create a reusable audience for broadcast sending and follow-up workflows.",
      label: "Audience name",
      placeholder: "First-time visitors",
      okLabel: "Next",
    });
    if (name === null) return;
    const trimmedName = String(name || "").trim();
    if (!trimmedName) {
      toast("Audience name is required.", "error");
      return;
    }

    const description = await promptAction({
      title: "Audience description",
      body: "Optional internal note so staff know when to use this audience.",
      label: "Description",
      placeholder: "People who visited in the last 30 days",
      okLabel: "Next",
    });
    if (description === null) return;

    const segment = await promptBroadcastSegment({
      title: "Audience segment",
      body: "Choose who should be included when this audience is used.",
    });
    if (!segment) return;

    await apiRequest("/api/admin/church-life/broadcast-audiences", {
      method: "POST",
      body: {
        name: trimmedName,
        description: String(description || "").trim(),
        segmentKey: segment.segmentKey,
        segmentTag: segment.segmentTag || undefined,
      },
    });
    toast("Audience saved.", "success");
    await loadOperationsWorkspace({ view: "broadcasts" });
    scrollToOperationsSection("communicationsMessagingCard");
  }

  async function createBroadcastTemplateFromPrompt() {
    const name = await promptAction({
      title: "New template",
      body: "Create a reusable broadcast template for repeat communication.",
      label: "Template name",
      placeholder: "Sunday reminder",
      okLabel: "Next",
    });
    if (name === null) return;
    const trimmedName = String(name || "").trim();
    if (!trimmedName) {
      toast("Template name is required.", "error");
      return;
    }

    const title = await promptAction({
      title: "Template title",
      body: "This becomes the broadcast title when the template is used.",
      label: "Title",
      placeholder: "See you this Sunday",
      okLabel: "Next",
    });
    if (title === null) return;
    const trimmedTitle = String(title || "").trim();
    if (!trimmedTitle) {
      toast("Template title is required.", "error");
      return;
    }

    const body = await promptAction({
      title: "Template body",
      body: "Write the reusable message body for this template.",
      label: "Message",
      placeholder: "Join us this Sunday at 09:00. We would love to worship with you.",
      okLabel: "Next",
    });
    if (body === null) return;
    const trimmedBody = String(body || "").trim();
    if (!trimmedBody) {
      toast("Template body is required.", "error");
      return;
    }

    const segment = await promptBroadcastSegment({
      title: "Default template audience",
      body: "Choose the default audience this template should target.",
    });
    if (!segment) return;

    await apiRequest("/api/admin/church-life/broadcast-templates", {
      method: "POST",
      body: {
        name: trimmedName,
        title: trimmedTitle,
        body: trimmedBody,
        defaultSegmentKey: segment.segmentKey,
        defaultSegmentTag: segment.segmentTag || undefined,
      },
    });
    toast("Template saved.", "success");
    await loadOperationsWorkspace({ view: "broadcasts" });
    scrollToOperationsSection("communicationsMessagingCard");
  }

  function syncOperationsGroupSubmitUi() {
    const groupName = String(el.operationsGroupNameInput?.value || "").trim();
    const groupType = String(el.operationsGroupTypeSelect?.value || "SMALL_GROUP")
      .trim()
      .toUpperCase();
    if (el.operationsGroupSubmitBtn) {
      el.operationsGroupSubmitBtn.textContent = "Create group";
    }
    if (el.operationsGroupDialogLabel) {
      el.operationsGroupDialogLabel.textContent = "Create group";
    }
    if (el.operationsGroupDialogTitle) {
      el.operationsGroupDialogTitle.textContent = groupName || "New group";
    }
    if (el.operationsGroupDialogMeta) {
      const groupTypeLabel = {
        SMALL_GROUP: "Small groups",
        MINISTRY: "Ministries",
        SERVE_TEAM: "Serve teams",
        CLASS: "Classes",
        OTHER: "Groups",
      }[groupType] || "Groups";
      el.operationsGroupDialogMeta.textContent = `${groupTypeLabel} stay clearer when the name, type, location, and notes are saved together here.`;
    }
  }

  function resetOperationsGroupForm() {
    if (el.operationsGroupForm) el.operationsGroupForm.reset();
    if (el.operationsGroupTypeSelect) el.operationsGroupTypeSelect.value = "SMALL_GROUP";
    syncOperationsGroupSubmitUi();
  }

  function readOperationsGroupFormValues() {
    const name = String(el.operationsGroupNameInput?.value || "").trim();
    const groupType = String(el.operationsGroupTypeSelect?.value || "SMALL_GROUP")
      .trim()
      .toUpperCase();
    const defaultLocation = String(el.operationsGroupLocationInput?.value || "").trim();
    const description = String(el.operationsGroupDescriptionInput?.value || "").trim();

    if (!name) throw new Error("Group name is required.");

    return {
      name,
      groupType: groupType || "SMALL_GROUP",
      defaultLocation: defaultLocation || null,
      description: description || null,
      active: true,
    };
  }

  function openOperationsGroupCreateDialog() {
    resetOperationsGroupForm();
    if (openOperationsGroupDialog()) {
      window.setTimeout(() => el.operationsGroupNameInput?.focus(), 20);
    }
  }

  async function submitOperationsGroup(event) {
    event?.preventDefault?.();
    const submitter = el.operationsGroupSubmitBtn;
    const payload = readOperationsGroupFormValues();
    try {
      setBusy(submitter, true, "Saving...", "Create group");
      const data = await apiRequest("/api/admin/church-life/groups", {
        method: "POST",
        body: payload,
      });
      state.operationsGroupId = String(data?.group?.id || "").trim();
      closeOperationsGroupDialog();
      toast("Group created.", "success");
      await loadOperationsWorkspace({ view: "groups" });
    } finally {
      setBusy(submitter, false, "Saving...", "Create group");
    }
  }

  async function toggleGroupActive(groupId) {
    const current = state.operationsGroupRows.find((row) => String(row?.id || "") === String(groupId || "")) || null;
    if (!current) return;
    const nextActive = current.active === false;
    const confirmed = await confirmAction({
      title: nextActive ? "Restore group" : "Pause group",
      body: `${nextActive ? "Restore" : "Pause"} ${current.name || "this group"}?`,
      okLabel: nextActive ? "Restore" : "Pause",
    });
    if (!confirmed) return;

    await apiRequest(`/api/admin/church-life/groups/${encodeURIComponent(groupId)}`, {
      method: "PATCH",
      body: { active: nextActive },
    });
    toast(`Group ${nextActive ? "restored" : "paused"}.`, "success");
    await loadOperationsWorkspace({ view: "groups" });
  }

  async function pickupChildrenCheckIn(checkInId) {
    const confirmed = await confirmAction({
      title: "Complete pickup",
      body: "Mark this child as picked up?",
      okLabel: "Complete pickup",
    });
    if (!confirmed) return;

    await apiRequest(`/api/admin/church-life/children-check-ins/${encodeURIComponent(checkInId)}/pickup`, {
      method: "POST",
      body: {},
    });
    toast("Child pickup recorded.", "success");
    await loadOperationsWorkspace({ view: "children" });
  }

  function operationsChildRowKey(row) {
    return String(row?.selectionKey || row?.id || "").trim();
  }

  function isEditableWalkInChildRow(row) {
    return String(row?.selectionKey || "")
      .trim()
      .toLowerCase()
      .startsWith("walkin:");
  }

  function isConnectGroupServiceRow(row) {
    return String(row?.serviceCategory || "").trim().toUpperCase() === "CONNECT_GROUP";
  }

  function findOperationsServiceRow(serviceId) {
    return state.operationsServiceRows.find((row) => String(row?.id || "") === String(serviceId || "").trim()) || null;
  }

  function findOperationsChildRow(rowKey) {
    const targetKey = String(rowKey || "").trim();
    return state.operationsChildrenRows.find((row) => operationsChildRowKey(row) === targetKey) || null;
  }

  function findOperationsChildrenCheckInRow(checkInId) {
    const targetId = String(checkInId || "").trim();
    return state.operationsChildrenCheckInRows.find((row) => String(row?.id || "").trim() === targetId) || null;
  }

  function normalizeOperationsChildrenEditorMode(mode) {
    const key = String(mode || "idle").trim().toLowerCase();
    if (key === "create-household" || key === "edit-household" || key === "edit-walkin") return key;
    return "idle";
  }

  function currentOperationsChildrenEditorRow() {
    const editorState = state.operationsChildrenEditor || createInitialOperationsChildrenEditorState();
    return findOperationsChildRow(editorState.rowKey) || editorState.contextRow || null;
  }

  function setOperationsChildrenEditorValues(values = {}) {
    const payload = createOperationsChildrenEditorDefaults(values);
    if (el.operationsChildrenParentRefInput) el.operationsChildrenParentRefInput.value = String(values?.parentRef || "");
    if (el.operationsChildrenChildNameInput) el.operationsChildrenChildNameInput.value = String(payload.childName || "");
    if (el.operationsChildrenDateOfBirthInput) el.operationsChildrenDateOfBirthInput.value = toDateInputValue(payload.dateOfBirth);
    if (el.operationsChildrenRelationshipInput) el.operationsChildrenRelationshipInput.value = String(payload.relationship || "CHILD");
    if (el.operationsChildrenSchoolGradeInput) el.operationsChildrenSchoolGradeInput.value = String(payload.schoolGrade || "");
    if (el.operationsChildrenParentNameInput) el.operationsChildrenParentNameInput.value = String(payload.parentName || "");
    if (el.operationsChildrenParentPhoneInput) el.operationsChildrenParentPhoneInput.value = String(payload.parentPhone || "");
    if (el.operationsChildrenParentEmailInput) el.operationsChildrenParentEmailInput.value = String(payload.parentEmail || "");
  }

  function readOperationsChildrenEditorValues() {
    return {
      parentRef: String(el.operationsChildrenParentRefInput?.value || "").trim(),
      childName: String(el.operationsChildrenChildNameInput?.value || "").trim(),
      dateOfBirth: String(el.operationsChildrenDateOfBirthInput?.value || "").trim(),
      relationship: String(el.operationsChildrenRelationshipInput?.value || "").trim(),
      schoolGrade: String(el.operationsChildrenSchoolGradeInput?.value || "").trim(),
      parentName: String(el.operationsChildrenParentNameInput?.value || "").trim(),
      parentPhone: String(el.operationsChildrenParentPhoneInput?.value || "").trim(),
      parentEmail: String(el.operationsChildrenParentEmailInput?.value || "").trim(),
    };
  }

  function renderOperationsChildrenParentSummary() {
    if (!el.operationsChildrenParentSummary) return;
    const editorState = state.operationsChildrenEditor || createInitialOperationsChildrenEditorState();
    const parent = editorState.parent || null;
    if (!parent?.memberPk) {
      el.operationsChildrenParentSummary.className = "operations-children-parent-summary empty-state";
      el.operationsChildrenParentSummary.textContent = "Look up a parent to attach this child profile to the correct household.";
      return;
    }

    const summaryParts = [
      formatContactLine(parent?.phone, parent?.email),
      parent?.memberId ? `Member ID: ${parent.memberId}` : "",
    ].filter(Boolean);

    el.operationsChildrenParentSummary.className = "operations-children-parent-summary";
    const strong = document.createElement("strong");
    strong.textContent = parent.fullName || "Parent found";
    const span = document.createElement("span");
    span.textContent = summaryParts.join(" | ") || "Saved member profile found in this church.";
    el.operationsChildrenParentSummary.replaceChildren(strong, span);
  }

  function renderOperationsChildrenEditorContext() {
    if (!el.operationsChildrenEditorContext) return;
    const mode = normalizeOperationsChildrenEditorMode(state.operationsChildrenEditor?.mode);
    const row = currentOperationsChildrenEditorRow();
    if (mode === "idle") {
      const empty = document.createElement("div");
      empty.className = "empty-state";
      empty.textContent = "Choose Add child profile or Edit to open the child form.";
      el.operationsChildrenEditorContext.replaceChildren(empty);
      return;
    }

    if (mode === "create-household") {
      const parent = state.operationsChildrenEditor?.parent || null;
      const card = document.createElement("div");
      card.className = "operations-children-context-card";
      const meta = createMetaLineNode("Household profile");
      const heading = document.createElement("h3");
      heading.textContent = "Create a saved child profile";
      const body = document.createElement("p");
      body.textContent = parent?.memberPk
        ? `This child will be saved under ${parent.fullName || "the selected parent"} and available in future children desk flows.`
        : "Start by finding the parent already saved in ChurPay, then complete the child profile details below.";
      card.append(meta, heading, body);
      el.operationsChildrenEditorContext.replaceChildren(card);
      return;
    }

    if (mode === "edit-walkin") {
      const contactLine = formatContactLine(row?.parentPhone, row?.parentEmail);
      const card = document.createElement("div");
      card.className = "operations-children-context-card";
      const meta = createMetaLineNode("Walk-in cleanup");
      const heading = document.createElement("h3");
      heading.textContent = row?.childName || row?.childMemberName || "Walk-in child";
      const body = document.createElement("p");
      body.textContent = contactLine
        ? `Update the walk-in record for ${row?.parentName || row?.parentMemberName || "this family"} so later check-ins stay clean.`
        : "Tidy the returning walk-in record so future children check-ins use clearer family context.";
      const metaWrap = document.createElement("div");
      metaWrap.className = "operations-children-context-meta";
      const source = document.createElement("span");
      source.textContent = labelizeToken(row?.source, "Walk in");
      const lastSeen = document.createElement("span");
      lastSeen.textContent = row?.lastSeenAt ? `Last seen ${formatDate(row.lastSeenAt)}` : "Editable walk-in record";
      metaWrap.append(source, lastSeen);
      card.append(meta, heading, body, metaWrap);
      el.operationsChildrenEditorContext.replaceChildren(card);
      return;
    }

    const card = document.createElement("div");
    card.className = "operations-children-context-card";
    const meta = createMetaLineNode("Saved household profile");
    const heading = document.createElement("h3");
    heading.textContent = row?.childName || row?.childMemberName || "Child profile";
    const body = document.createElement("p");
    body.textContent =
      row?.parentMemberName || row?.parentName
        ? `Update the saved child profile linked to ${row.parentMemberName || row.parentName}.`
        : "Update the saved household child profile details below.";
    const metaWrap = document.createElement("div");
    metaWrap.className = "operations-children-context-meta";
    const source = document.createElement("span");
    source.textContent = labelizeToken(row?.source, "Household");
    const lastSeen = document.createElement("span");
    lastSeen.textContent = row?.lastSeenAt ? `Last seen ${formatDate(row.lastSeenAt)}` : "Saved child profile";
    metaWrap.append(source, lastSeen);
    card.append(meta, heading, body, metaWrap);
    el.operationsChildrenEditorContext.replaceChildren(card);
  }

  function renderOperationsChildrenEditorVisibility(mode) {
    const walkInMode = mode === "edit-walkin";
    if (el.operationsChildrenParentLookupSection) {
      el.operationsChildrenParentLookupSection.classList.toggle("hidden", mode !== "create-household");
    }
    if (el.operationsChildrenWalkInFields) {
      el.operationsChildrenWalkInFields.classList.toggle("hidden", !walkInMode);
    }
    [el.operationsChildrenDateOfBirthInput, el.operationsChildrenRelationshipInput, el.operationsChildrenSchoolGradeInput].forEach(
      (input) => {
        const field = input?.closest("label.field");
        if (field) field.classList.toggle("hidden", walkInMode);
      }
    );
  }

  function renderOperationsChildrenEditor() {
    const editorState = state.operationsChildrenEditor || createInitialOperationsChildrenEditorState();
    const mode = normalizeOperationsChildrenEditorMode(editorState.mode);
    const active = mode !== "idle";

    if (el.operationsChildrenEditorCard) {
      el.operationsChildrenEditorCard.classList.toggle("is-active", active);
    }
    if (el.operationsChildrenEditorForm) {
      el.operationsChildrenEditorForm.classList.toggle("hidden", !active);
    }
    if (el.operationsChildrenEditorCancelBtn) {
      el.operationsChildrenEditorCancelBtn.classList.toggle("hidden", !active);
    }

    renderOperationsChildrenEditorVisibility(mode);
    renderOperationsChildrenParentSummary();
    renderOperationsChildrenEditorContext();

    if (el.operationsChildrenEditorLabel) {
      el.operationsChildrenEditorLabel.textContent =
        mode === "create-household"
          ? "Create child profile"
          : mode === "edit-walkin"
            ? "Edit walk-in child"
            : mode === "edit-household"
              ? "Edit child profile"
              : "Child profile editor";
    }
    if (el.operationsChildrenEditorTitle) {
      const row = currentOperationsChildrenEditorRow();
      el.operationsChildrenEditorTitle.textContent =
        mode === "create-household"
          ? "New household child"
          : row?.childName || row?.childMemberName || (mode === "edit-walkin" ? "Edit walk-in child" : "Edit child profile");
    }
    if (el.operationsChildrenEditorMeta) {
      const copy = {
        idle: "Use this form to manage household child profiles and walk-in records.",
        "create-household":
          "Create a saved household child profile using the same fields already used in ChurPay.",
        "edit-household": "Update the saved child profile without leaving the Children workspace.",
        "edit-walkin": "Update the walk-in child and parent contact details here.",
      };
      el.operationsChildrenEditorMeta.textContent = copy[mode] || copy.idle;
    }
    if (el.operationsChildrenEditorSaveBtn) {
      el.operationsChildrenEditorSaveBtn.textContent =
        mode === "create-household" ? "Save child profile" : "Save changes";
    }

    if (active) {
      openOperationsChildrenDialog();
    } else {
      closeOperationsChildrenDialog();
    }
  }

  function closeOperationsChildrenEditor() {
    state.operationsChildrenEditor = createInitialOperationsChildrenEditorState();
    setOperationsChildrenEditorValues(createOperationsChildrenEditorDefaults());
    renderOperationsChildrenEditor();
  }

  function resetOperationsChildrenEditorToDefaults() {
    const editorState = state.operationsChildrenEditor || createInitialOperationsChildrenEditorState();
    state.operationsChildrenEditor = Object.assign({}, editorState, {
      parent: editorState.initialParent || null,
      parentRef: editorState.initialParentRef || "",
    });
    setOperationsChildrenEditorValues(
      Object.assign({}, editorState.defaults || createOperationsChildrenEditorDefaults(), {
        parentRef: editorState.initialParentRef || "",
      })
    );
    renderOperationsChildrenEditor();
  }

  function focusOperationsChildrenEditor() {
    const mode = normalizeOperationsChildrenEditorMode(state.operationsChildrenEditor?.mode);
    const focusTarget =
      mode === "create-household" ? el.operationsChildrenParentRefInput : el.operationsChildrenChildNameInput;
    if (!focusTarget) return;
    window.setTimeout(() => focusTarget.focus(), 20);
  }

  function openOperationsChildrenCreateEditor() {
    state.operationsChildrenEditor = {
      mode: "create-household",
      rowKey: "",
      childId: "",
      parentMemberPk: "",
      selectionKey: "",
      parent: null,
      initialParent: null,
      parentRef: "",
      initialParentRef: "",
      defaults: createOperationsChildrenEditorDefaults(),
      contextRow: null,
    };
    setOperationsChildrenEditorValues(Object.assign({}, state.operationsChildrenEditor.defaults, { parentRef: "" }));
    renderOperationsChildrenEditor();
    focusOperationsChildrenEditor();
  }

  function openOperationsChildrenEditEditor(rowKey) {
    const row = findOperationsChildRow(rowKey);
    if (!row) throw new Error("Child profile not found.");

    if (String(row?.source || "").toUpperCase() === "WALK_IN") {
      if (!isEditableWalkInChildRow(row)) {
        throw new Error("This returning child needs a saved household profile. Use Add child profile first.");
      }
      state.operationsChildrenEditor = {
        mode: "edit-walkin",
        rowKey: operationsChildRowKey(row),
        childId: "",
        parentMemberPk: "",
        selectionKey: String(row?.selectionKey || "").trim(),
        parent: null,
        initialParent: null,
        parentRef: "",
        initialParentRef: "",
        defaults: createOperationsChildrenEditorDefaults({
          childName: row?.childName || row?.childMemberName || "",
          parentName: row?.parentMemberName || row?.parentName || "",
          parentPhone: row?.parentPhone || "",
          parentEmail: row?.parentEmail || "",
        }),
        contextRow: row,
      };
    } else {
      const parentMemberPk = String(row?.parentMemberPk || row?.parentMemberPks?.[0] || "").trim();
      const childId = String(row?.id || "").trim();
      if (!parentMemberPk || !childId) {
        throw new Error("This child profile cannot be edited from the current record.");
      }
      state.operationsChildrenEditor = {
        mode: "edit-household",
        rowKey: operationsChildRowKey(row),
        childId,
        parentMemberPk,
        selectionKey: "",
        parent: null,
        initialParent: null,
        parentRef: "",
        initialParentRef: "",
        defaults: createOperationsChildrenEditorDefaults({
          childName: row?.childName || row?.childMemberName || "",
          dateOfBirth: toDateInputValue(row?.dateOfBirth),
          relationship: String(row?.relationship || row?.relationshipType || "CHILD").trim() || "CHILD",
          schoolGrade: row?.schoolGrade || "",
        }),
        contextRow: row,
      };
    }

    setOperationsChildrenEditorValues(
      Object.assign({}, state.operationsChildrenEditor.defaults, { parentRef: state.operationsChildrenEditor.parentRef || "" })
    );
    renderOperationsChildrenEditor();
    focusOperationsChildrenEditor();
  }

  async function lookupOperationsChildrenEditorParent() {
    const parentRef = String(el.operationsChildrenParentRefInput?.value || "").trim();
    if (!parentRef) {
      toast("Parent phone, email, or member ID is required.", "error");
      return;
    }

    setBusy(el.operationsChildrenParentLookupBtn, true, "Finding...", "Find household");
    try {
      const parent = await resolveOperationsParentMember(parentRef);
      state.operationsChildrenEditor = Object.assign({}, state.operationsChildrenEditor, {
        parent,
        parentRef,
      });
      renderOperationsChildrenEditor();
      toast("Parent household found.", "success");
      window.setTimeout(() => el.operationsChildrenChildNameInput?.focus(), 20);
    } finally {
      setBusy(el.operationsChildrenParentLookupBtn, false, "Finding...", "Find household");
    }
  }

  async function submitOperationsChildrenEditor(event) {
    event?.preventDefault?.();

    const mode = normalizeOperationsChildrenEditorMode(state.operationsChildrenEditor?.mode);
    if (mode === "idle") return;

    const submitter = event?.submitter || el.operationsChildrenEditorSaveBtn;
    setBusy(submitter, true, "Saving...", mode === "create-household" ? "Save child profile" : "Save changes");

    try {
      const values = readOperationsChildrenEditorValues();
      if (!values.childName) {
        throw new Error("Child name is required.");
      }

      if (mode === "create-household") {
        let parent = state.operationsChildrenEditor?.parent || null;
        if (!parent?.memberPk) {
          if (!values.parentRef) {
            throw new Error("Find the parent household before saving the child profile.");
          }
          parent = await resolveOperationsParentMember(values.parentRef);
          state.operationsChildrenEditor = Object.assign({}, state.operationsChildrenEditor, {
            parent,
            parentRef: values.parentRef,
          });
          renderOperationsChildrenEditor();
        }

        await apiRequest(`/api/admin/church-life/member-profiles/${encodeURIComponent(parent.memberPk)}/children`, {
          method: "POST",
          body: {
            childName: values.childName,
            dateOfBirth: values.dateOfBirth || null,
            relationship: values.relationship || "CHILD",
            schoolGrade: values.schoolGrade || null,
            shareAddress: true,
          },
        });
        toast("Child profile added.", "success");
      } else if (mode === "edit-walkin") {
        const selectionKey = String(state.operationsChildrenEditor?.selectionKey || "").trim();
        if (!selectionKey) {
          throw new Error("This walk-in child record cannot be edited right now.");
        }

        await apiRequest(`/api/admin/church-life/children-household/walk-ins/${encodeURIComponent(selectionKey)}`, {
          method: "PATCH",
          body: {
            childName: values.childName,
            parentName: values.parentName || null,
            parentPhone: values.parentPhone || null,
            parentEmail: values.parentEmail || null,
          },
        });
        toast("Child profile updated.", "success");
      } else {
        const parentMemberPk = String(state.operationsChildrenEditor?.parentMemberPk || "").trim();
        const childId = String(state.operationsChildrenEditor?.childId || "").trim();
        if (!parentMemberPk || !childId) {
          throw new Error("This child profile cannot be edited from the current record.");
        }

        await apiRequest(
          `/api/admin/church-life/member-profiles/${encodeURIComponent(parentMemberPk)}/children/${encodeURIComponent(childId)}`,
          {
            method: "PATCH",
            body: {
              childName: values.childName,
              dateOfBirth: values.dateOfBirth || null,
              relationship: values.relationship || "CHILD",
              schoolGrade: values.schoolGrade || null,
            },
          }
        );
        toast("Child profile updated.", "success");
      }

      closeOperationsChildrenEditor();
      await loadOperationsWorkspace({ view: "children" });
    } finally {
      setBusy(submitter, false, "Saving...", mode === "create-household" ? "Save child profile" : "Save changes");
    }
  }

  async function ensureOperationsServiceRows() {
    if (Array.isArray(state.operationsServiceRows) && state.operationsServiceRows.length) return state.operationsServiceRows;
    const data = await apiRequest("/api/admin/church-life/services" + buildQuery({ limit: 40 }));
    const rows = Array.isArray(data?.services) ? data.services : [];
    state.operationsServiceRows = rows;
    return rows;
  }

  async function pickOperationalService(preferredServiceId = "") {
    const requestedId = String(preferredServiceId || "").trim();
    const rows = await ensureOperationsServiceRows();
    if (!rows.length) return null;

    if (requestedId) {
      const requested = rows.find((row) => String(row?.id || "") === requestedId);
      if (requested) return requested;
    }

    const usableRows = rows.filter((row) => !isConnectGroupServiceRow(row));
    const publishedRows = usableRows.filter((row) => row?.published !== false);
    const todayIso = isoTodayLocal();
    const upcomingRows = publishedRows
      .filter((row) => String(row?.serviceDate || "") >= todayIso)
      .sort((left, right) => {
        const dateCompare = String(left?.serviceDate || "").localeCompare(String(right?.serviceDate || ""));
        if (dateCompare !== 0) return dateCompare;
        return String(left?.startsAt || "").localeCompare(String(right?.startsAt || ""));
      });

    return upcomingRows[0] || publishedRows[0] || usableRows[0] || rows[0] || null;
  }

  async function resolveOperationsParentMember(parentRef) {
    const lookup = String(parentRef || "").trim();
    if (!lookup) throw new Error("Parent phone, email, or member ID is required.");

    const data = await loadAdminChildrenHouseholdData({ parentRef: lookup, limit: 1 });
    if (data?.unavailable) {
      throw new Error(data?.error || "Children household lookup is unavailable right now.");
    }
    const parent = data?.parent || null;
    if (!parent?.memberPk) {
      throw new Error("Parent was not found in this church. Use phone, email, or member ID.");
    }
    return parent;
  }

  function syncOperationsServiceSubmitUi() {
    const editing = !!String(el.operationsServiceIdInput?.value || "").trim();
    const serviceName = String(el.operationsServiceNameInput?.value || "").trim();
    const status = String(el.operationsServiceStatusSelect?.value || "PUBLISHED").trim().toUpperCase();
    if (el.operationsServiceSubmitBtn) {
      el.operationsServiceSubmitBtn.textContent = editing ? "Update service" : "Create service";
    }
    if (el.operationsServiceDialogLabel) {
      el.operationsServiceDialogLabel.textContent = editing ? "Edit service" : "Create service";
    }
    if (el.operationsServiceDialogTitle) {
      el.operationsServiceDialogTitle.textContent = editing
        ? serviceName || "Edit service"
        : serviceName || "New service";
    }
    if (el.operationsServiceDialogMeta) {
      el.operationsServiceDialogMeta.textContent = editing
        ? `Update the service details here. ${status === "DRAFT" ? "Draft services stay out of check-in until you publish them." : "Published services stay ready for the desk flows."}`
        : "Create the service here, then use Services & Check-ins to run member, visitor, and kids desk work.";
    }
  }

  function resetOperationsServiceForm() {
    if (el.operationsServiceForm) el.operationsServiceForm.reset();
    if (el.operationsServiceIdInput) el.operationsServiceIdInput.value = "";
    if (el.operationsServiceDateInput) el.operationsServiceDateInput.value = isoTodayLocal();
    if (el.operationsServiceStatusSelect) el.operationsServiceStatusSelect.value = "PUBLISHED";
    syncOperationsServiceSubmitUi();
  }

  function fillOperationsServiceForm(row = {}) {
    if (el.operationsServiceIdInput) el.operationsServiceIdInput.value = String(row?.id || "").trim();
    if (el.operationsServiceNameInput) el.operationsServiceNameInput.value = String(row?.serviceName || "").trim();
    if (el.operationsServiceDateInput) {
      el.operationsServiceDateInput.value = toDateInputValue(row?.serviceDate || row?.startsAt || isoTodayLocal());
    }
    if (el.operationsServiceStartsAtInput) el.operationsServiceStartsAtInput.value = toTimeInputValue(row?.startsAt);
    if (el.operationsServiceEndsAtInput) el.operationsServiceEndsAtInput.value = toTimeInputValue(row?.endsAt);
    if (el.operationsServiceLocationInput) el.operationsServiceLocationInput.value = String(row?.location || "").trim();
    if (el.operationsServiceStatusSelect) {
      el.operationsServiceStatusSelect.value = row?.published === false ? "DRAFT" : "PUBLISHED";
    }
    syncOperationsServiceSubmitUi();
  }

  function readOperationsServiceFormValues() {
    const id = String(el.operationsServiceIdInput?.value || "").trim();
    const serviceName = String(el.operationsServiceNameInput?.value || "").trim();
    const serviceDate = String(el.operationsServiceDateInput?.value || "").trim();
    const startsAtValue = String(el.operationsServiceStartsAtInput?.value || "").trim();
    const endsAtValue = String(el.operationsServiceEndsAtInput?.value || "").trim();
    const location = String(el.operationsServiceLocationInput?.value || "").trim();
    const status = String(el.operationsServiceStatusSelect?.value || "PUBLISHED").trim().toUpperCase();

    if (!serviceName) throw new Error("Service name is required.");
    if (!serviceDate) throw new Error("Service date is required.");
    if (endsAtValue && !startsAtValue) throw new Error("Add a start time before the end time.");

    const startsAt = startsAtValue ? buildIsoDateTime(serviceDate, startsAtValue) : null;
    const endsAt = endsAtValue ? buildIsoDateTime(serviceDate, endsAtValue) : null;
    if (startsAt && endsAt && new Date(endsAt).getTime() < new Date(startsAt).getTime()) {
      throw new Error("End time must be after the start time.");
    }

    return {
      id,
      payload: {
        serviceName,
        serviceDate,
        startsAt,
        endsAt,
        location: location || null,
        published: status !== "DRAFT",
      },
    };
  }

  function openOperationsServiceCreateDialog() {
    resetOperationsServiceForm();
    if (openOperationsServiceDialog()) {
      window.setTimeout(() => el.operationsServiceNameInput?.focus(), 20);
    }
  }

  function openOperationsServiceEditDialog(row = {}) {
    resetOperationsServiceForm();
    fillOperationsServiceForm(row);
    if (openOperationsServiceDialog()) {
      window.setTimeout(() => el.operationsServiceNameInput?.focus(), 20);
    }
  }

  async function submitOperationsService(event) {
    event?.preventDefault?.();
    const submitter = el.operationsServiceSubmitBtn;
    const { id, payload } = readOperationsServiceFormValues();
    try {
      setBusy(submitter, true, "Saving...", id ? "Update service" : "Create service");
      await apiRequest(id ? `/api/admin/church-life/services/${encodeURIComponent(id)}` : "/api/admin/church-life/services", {
        method: id ? "PATCH" : "POST",
        body: payload,
      });
      state.operationsServiceRows = [];
      closeOperationsServiceDialog();
      toast(id ? "Service updated." : "Service created.", "success");
      await loadOperationsWorkspace({ view: "services" });
    } finally {
      setBusy(submitter, false, "Saving...", id ? "Update service" : "Create service");
    }
  }

  async function openServiceStreamLink(serviceId) {
    const data = await apiRequest(`/api/admin/church-life/services/${encodeURIComponent(serviceId)}/stream-link`);
    const link = String(data?.stream?.link || "").trim();
    if (!link) throw new Error("Stream link is not available for this service.");

    await copyToClipboard(link, "Service stream link copied.");
    const popup = window.open(link, "_blank", "noopener,noreferrer");
    if (!popup) {
      toast("Stream link copied. Paste it into a browser if a new tab did not open.", "info", 4200);
    }
  }

  async function checkInMemberToServiceFromPrompt(serviceId = "") {
    const service = await pickOperationalService(serviceId);
    if (!service?.id) throw new Error("Add and publish a service first.");
    if (isConnectGroupServiceRow(service)) throw new Error("This service is managed from Groups.");

    const memberRef = await promptAction({
      title: "Member check-in",
      body: `Check a person into ${service.serviceName || "this service"} on ${formatDateOnly(service.serviceDate)} using phone, email, or member ID.`,
      label: "Phone, email, or member ID",
      placeholder: "0710000000",
      okLabel: "Check in member",
    });
    if (memberRef === null) return;
    if (!String(memberRef || "").trim()) {
      toast("Phone, email, or member ID is required.", "error");
      return;
    }

    await apiRequest("/api/admin/church-life/check-ins/usher", {
      method: "POST",
      body: {
        serviceId: service.id,
        memberRef: String(memberRef || "").trim(),
      },
    });

    state.operationsServiceRows = [];
    toast("Member checked in.", "success");
    await loadOperationsWorkspace({ view: "services" });
  }

  async function checkInVisitorToServiceFromPrompt(serviceId = "") {
    const service = await pickOperationalService(serviceId);
    if (!service?.id) throw new Error("Add and publish a service first.");
    if (isConnectGroupServiceRow(service)) throw new Error("This service is managed from Groups.");

    const visitorName = await promptAction({
      title: "Visitor check-in",
      body: `Capture the visitor for ${service.serviceName || "this service"} on ${formatDateOnly(service.serviceDate)}.`,
      label: "Visitor name",
      placeholder: "Guest name",
      okLabel: "Next",
    });
    if (visitorName === null) return;
    if (!String(visitorName || "").trim()) {
      toast("Visitor name is required.", "error");
      return;
    }

    const visitorPhone = await promptAction({
      title: "Visitor phone",
      body: "Optional, but helpful for follow-up.",
      label: "Phone",
      placeholder: "0710000000",
      okLabel: "Next",
    });
    if (visitorPhone === null) return;

    const visitorEmail = await promptAction({
      title: "Visitor email",
      body: "Optional. Leave blank if you do not have it.",
      label: "Email",
      placeholder: "guest@example.com",
      okLabel: "Check in visitor",
      inputType: "email",
    });
    if (visitorEmail === null) return;

    await apiRequest("/api/admin/church-life/check-ins/usher", {
      method: "POST",
      body: {
        serviceId: service.id,
        checkInSubject: "VISITOR",
        visitorName: String(visitorName || "").trim(),
        visitorPhone: String(visitorPhone || "").trim() || null,
        visitorEmail: String(visitorEmail || "").trim() || null,
      },
    });

    state.operationsServiceRows = [];
    toast("Visitor checked in and added to Church Life.", "success");
    await loadOperationsWorkspace({ view: "services" });
  }

  async function registerDoorPersonFromPrompt() {
    const fullName = await promptAction({
      title: "Register member",
      body: "Create or refresh the member profile before check-in.",
      label: "Full name",
      placeholder: "Member full name",
      okLabel: "Next",
    });
    if (fullName === null) return;
    if (!String(fullName || "").trim()) {
      toast("Full name is required.", "error");
      return;
    }

    const phone = await promptAction({
      title: "Phone",
      body: "Phone or email is required.",
      label: "Phone",
      placeholder: "0710000000",
      okLabel: "Next",
    });
    if (phone === null) return;

    const email = await promptAction({
      title: "Email",
      body: "Optional if phone is provided.",
      label: "Email",
      placeholder: "member@example.com",
      okLabel: "Next",
      inputType: "email",
    });
    if (email === null) return;
    if (!String(phone || "").trim() && !String(email || "").trim()) {
      toast("Phone or email is required.", "error");
      return;
    }

    const dateOfBirth = await promptAction({
      title: "Date of birth",
      body: "This is required to complete the member record.",
      label: "Date of birth",
      okLabel: "Register member",
      inputType: "date",
    });
    if (dateOfBirth === null) return;
    if (!String(dateOfBirth || "").trim()) {
      toast("Date of birth is required.", "error");
      return;
    }

    const data = await apiRequest("/api/admin/church-life/check-ins/register-member", {
      method: "POST",
      body: {
        fullName: String(fullName || "").trim(),
        phone: String(phone || "").trim() || null,
        email: String(email || "").trim() || null,
        dateOfBirth: String(dateOfBirth || "").trim(),
      },
    });

    const member = data?.member || {};
    const memberRef = String(member?.phone || phone || member?.email || email || "").trim();
    const service = await pickOperationalService();

    toast(data?.existing ? "Person updated and ready." : "Person registered.", "success");

    if (service?.id && memberRef) {
      const confirmCheckIn = await confirmAction({
        title: "Check into service now?",
        body: `Check ${member.fullName || fullName} into ${service.serviceName || "the next service"} on ${formatDateOnly(
          service.serviceDate
        )}?`,
        okLabel: "Check in now",
      });
      if (confirmCheckIn) {
        await apiRequest("/api/admin/church-life/check-ins/usher", {
          method: "POST",
          body: {
            serviceId: service.id,
            memberRef,
          },
        });
        toast("Person registered and checked in.", "success");
      }
    }

    state.operationsServiceRows = [];
    await loadOperationsWorkspace({ view: "services" });
  }

  async function addChildProfileFromPrompt() {
    const parentRef = await promptAction({
      title: "Add child profile",
      body: "Use the parent phone, email, or member ID already in ChurPay.",
      label: "Parent lookup",
      placeholder: "Phone, email, or member ID",
      okLabel: "Next",
    });
    if (parentRef === null) return;

    const parent = await resolveOperationsParentMember(parentRef);

    const childName = await promptAction({
      title: "Child name",
      body: `Create a child profile under ${parent.fullName || "this parent"}.`,
      label: "Child name",
      placeholder: "Child full name",
      okLabel: "Next",
    });
    if (childName === null) return;
    if (!String(childName || "").trim()) {
      toast("Child name is required.", "error");
      return;
    }

    const dateOfBirth = await promptAction({
      title: "Date of birth",
      body: "Optional, but helpful for age grouping.",
      label: "Date of birth",
      okLabel: "Next",
      inputType: "date",
    });
    if (dateOfBirth === null) return;

    const schoolGrade = await promptAction({
      title: "School grade",
      body: "Optional. Leave blank if you do not have it.",
      label: "School grade",
      placeholder: "Grade 4",
      okLabel: "Add child",
    });
    if (schoolGrade === null) return;

    await apiRequest(`/api/admin/church-life/member-profiles/${encodeURIComponent(parent.memberPk)}/children`, {
      method: "POST",
      body: {
        childName: String(childName || "").trim(),
        dateOfBirth: String(dateOfBirth || "").trim() || null,
        schoolGrade: String(schoolGrade || "").trim() || null,
        relationship: "CHILD",
        shareAddress: true,
      },
    });

    toast("Child profile added.", "success");
    await loadOperationsWorkspace({ view: "children" });
  }

  async function editChildProfileFromPrompt(rowKey) {
    const row = findOperationsChildRow(rowKey);
    if (!row) throw new Error("Child profile not found.");

    if (String(row?.source || "").toUpperCase() === "WALK_IN") {
      if (!isEditableWalkInChildRow(row)) {
        throw new Error("This returning child needs a saved household profile. Use Add child profile first.");
      }

      const childName = await promptAction({
        title: "Edit walk-in child",
        body: "Update the walk-in record so tomorrow's data is clean.",
        label: "Child name",
        placeholder: "Child name",
        value: row?.childName || row?.childMemberName || "",
        okLabel: "Next",
      });
      if (childName === null) return;
      if (!String(childName || "").trim()) {
        toast("Child name is required.", "error");
        return;
      }

      const parentName = await promptAction({
        title: "Parent name",
        body: "Optional, but recommended.",
        label: "Parent name",
        placeholder: "Parent name",
        value: row?.parentMemberName || row?.parentName || "",
        okLabel: "Next",
      });
      if (parentName === null) return;

      const parentPhone = await promptAction({
        title: "Parent phone",
        body: "Optional.",
        label: "Parent phone",
        placeholder: "0710000000",
        value: row?.parentPhone || "",
        okLabel: "Next",
      });
      if (parentPhone === null) return;

      const parentEmail = await promptAction({
        title: "Parent email",
        body: "Optional.",
        label: "Parent email",
        placeholder: "parent@example.com",
        value: row?.parentEmail || "",
        okLabel: "Save child",
        inputType: "email",
      });
      if (parentEmail === null) return;

      await apiRequest(
        `/api/admin/church-life/children-household/walk-ins/${encodeURIComponent(String(row.selectionKey || "").trim())}`,
        {
          method: "PATCH",
          body: {
            childName: String(childName || "").trim(),
            parentName: String(parentName || "").trim() || null,
            parentPhone: String(parentPhone || "").trim() || null,
            parentEmail: String(parentEmail || "").trim() || null,
          },
        }
      );
    } else {
      const parentMemberPk = String(row?.parentMemberPk || row?.parentMemberPks?.[0] || "").trim();
      const childId = String(row?.id || "").trim();
      if (!parentMemberPk || !childId) {
        throw new Error("This child profile cannot be edited from the current record.");
      }

      const childName = await promptAction({
        title: "Edit child profile",
        body: `Update ${row?.childName || row?.childMemberName || "this child"} for tomorrow's service.`,
        label: "Child name",
        placeholder: "Child name",
        value: row?.childName || row?.childMemberName || "",
        okLabel: "Next",
      });
      if (childName === null) return;
      if (!String(childName || "").trim()) {
        toast("Child name is required.", "error");
        return;
      }

      const dateOfBirth = await promptAction({
        title: "Date of birth",
        body: "Optional.",
        label: "Date of birth",
        value: toDateInputValue(row?.dateOfBirth),
        okLabel: "Next",
        inputType: "date",
      });
      if (dateOfBirth === null) return;

      const schoolGrade = await promptAction({
        title: "School grade",
        body: "Optional.",
        label: "School grade",
        placeholder: "Grade 4",
        value: row?.schoolGrade || "",
        okLabel: "Save child",
      });
      if (schoolGrade === null) return;

      await apiRequest(
        `/api/admin/church-life/member-profiles/${encodeURIComponent(parentMemberPk)}/children/${encodeURIComponent(childId)}`,
        {
          method: "PATCH",
          body: {
            childName: String(childName || "").trim(),
            dateOfBirth: String(dateOfBirth || "").trim() || null,
            schoolGrade: String(schoolGrade || "").trim() || null,
          },
        }
      );
    }

    toast("Child profile updated.", "success");
    await loadOperationsWorkspace({ view: "children" });
  }

  async function checkInChildFromRow(rowKey) {
    const row = findOperationsChildRow(rowKey);
    if (!row) throw new Error("Child profile not found.");

    const service = state.operationsChildrenService?.id
      ? state.operationsChildrenService
      : await pickOperationalService();
    if (!service?.id) throw new Error("Add and publish a service first.");

    const source = String(row?.source || "").toUpperCase();
    const body = { serviceId: service.id };
    if (source === "HOUSEHOLD") {
      body.householdChildId = String(row?.id || row?.householdChildIds?.[0] || "").trim();
    } else {
      body.childName = String(row?.childName || row?.childMemberName || "").trim();
      body.parentName = String(row?.parentMemberName || row?.parentName || "").trim() || null;
      body.parentPhone = String(row?.parentPhone || "").trim() || null;
      body.parentEmail = String(row?.parentEmail || "").trim() || null;
    }

    if (!body.householdChildId && !body.childName) {
      throw new Error("This child record is missing the details needed for check-in.");
    }

    await apiRequest("/api/admin/church-life/children-check-ins", {
      method: "POST",
      body,
    });

    state.operationsServiceRows = [];
    toast("Child checked in.", "success");
    await loadOperationsWorkspace({ view: "children" });
  }

  async function walkInChildCheckinFromPrompt() {
    const service = state.operationsChildrenService?.id
      ? state.operationsChildrenService
      : await pickOperationalService();
    if (!service?.id) throw new Error("Add and publish a service first.");

    const childName = await promptAction({
      title: "Walk-in child check-in",
      body: `Capture a walk-in child for ${service.serviceName || "the next service"} on ${formatDateOnly(service.serviceDate)}.`,
      label: "Child name",
      placeholder: "Child name",
      okLabel: "Next",
    });
    if (childName === null) return;
    if (!String(childName || "").trim()) {
      toast("Child name is required.", "error");
      return;
    }

    const parentName = await promptAction({
      title: "Parent name",
      body: "Optional, but recommended.",
      label: "Parent name",
      placeholder: "Parent name",
      okLabel: "Next",
    });
    if (parentName === null) return;

    const parentPhone = await promptAction({
      title: "Parent phone",
      body: "Optional.",
      label: "Parent phone",
      placeholder: "0710000000",
      okLabel: "Next",
    });
    if (parentPhone === null) return;

    const parentEmail = await promptAction({
      title: "Parent email",
      body: "Optional.",
      label: "Parent email",
      placeholder: "parent@example.com",
      okLabel: "Check in child",
      inputType: "email",
    });
    if (parentEmail === null) return;

    await apiRequest("/api/admin/church-life/children-check-ins", {
      method: "POST",
      body: {
        serviceId: service.id,
        childName: String(childName || "").trim(),
        parentName: String(parentName || "").trim() || null,
        parentPhone: String(parentPhone || "").trim() || null,
        parentEmail: String(parentEmail || "").trim() || null,
      },
    });

    state.operationsServiceRows = [];
    toast("Walk-in child checked in.", "success");
    await loadOperationsWorkspace({ view: "children" });
  }

  async function onSaveChurch(event) {
    event.preventDefault();
    const busyLabel = state.church ? "Updating..." : "Creating...";
    setBusy(el.saveChurchBtn, true, busyLabel, state.church ? "Update church" : "Create church");

    try {
      const name = (el.churchNameInput.value || "").trim();
      const joinCode = (el.joinCodeInput.value || "").trim().toUpperCase();
      const logoUrl = String(el.churchLogoUrlInput?.value || "").trim();
      if (!name) throw new Error("Church name is required");
      if (!logoUrl) throw new Error("Church logo is required. Upload a logo or paste a logo URL.");

      const body = { name, logoUrl };
      if (joinCode) body.joinCode = joinCode;

      if (state.church) {
        await apiRequest("/api/auth/church/me", { method: "PATCH", body });
      } else {
        await apiRequest("/api/auth/church/me", { method: "POST", body });
      }

      await Promise.all([loadChurch(), loadProfile()]);
      toast("Church profile saved.", "success");
    } catch (err) {
      if (err.status === 401) return; // apiRequest already triggered logout
      toast(err.message || "Could not save church.", "error");
    } finally {
      setBusy(el.saveChurchBtn, false, busyLabel, state.church ? "Update church" : "Create church");
    }
  }

  async function onSaveAdminProfile(event) {
    event.preventDefault();
    setBusy(el.saveAdminProfileBtn, true, "Updating...", "Update profile");

    try {
      const payload = {
        fullName: (el.adminFullNameInput.value || "").trim(),
        phone: (el.adminPhoneInput.value || "").trim(),
        email: (el.adminEmailInput.value || "").trim(),
      };

      const password = (el.adminPasswordInput.value || "").trim();
      const passwordConfirm = (el.adminPasswordConfirmInput?.value || "").trim();
      if (password) {
        if (password !== passwordConfirm) {
          throw new Error("Password confirmation does not match");
        }
        payload.password = password;
      }

      Object.keys(payload).forEach((k) => {
        if (payload[k] === "") delete payload[k];
      });

      if (!Object.keys(payload).length) {
        throw new Error("No profile changes supplied");
      }

      await apiRequest("/api/auth/profile/me", {
        method: "PATCH",
        body: payload,
      });

      el.adminPasswordInput.value = "";
      if (el.adminPasswordConfirmInput) el.adminPasswordConfirmInput.value = "";
      await loadProfile();
      toast("Profile updated.", "success");
    } catch (err) {
      if (err.status === 401) return; // apiRequest already triggered logout
      toast(err.message || "Could not update profile.", "error");
    } finally {
      setBusy(el.saveAdminProfileBtn, false, "Updating...", "Update profile");
    }
  }

  function readTxFiltersFromInputs() {
    state.txFilters.search = (el.txSearchInput.value || "").trim();
    state.txFilters.fundId = el.txFundSelect.value || "";
    state.txFilters.channel = el.txChannelSelect.value || "";
    state.txFilters.status = el.txStatusSelect.value || "";
    state.txFilters.from = el.txFromInput.value || "";
    state.txFilters.to = el.txToInput.value || "";
    state.txFilters.limit = Math.max(1, Math.min(200, Number(el.txLimitInput.value || 50)));
  }

  function writeTxFiltersToInputs() {
    el.txSearchInput.value = state.txFilters.search;
    el.txFundSelect.value = state.txFilters.fundId;
    el.txChannelSelect.value = state.txFilters.channel;
    el.txStatusSelect.value = state.txFilters.status;
    el.txFromInput.value = state.txFilters.from;
    el.txToInput.value = state.txFilters.to;
    el.txLimitInput.value = String(state.txFilters.limit || 50);
  }

  function resetTransactionFilters() {
    state.txFilters = {
      search: "",
      fundId: "",
      channel: "",
      status: "",
      from: "",
      to: "",
      limit: 50,
    };
    state.txMeta.offset = 0;
    writeTxFiltersToInputs();
  }

  function readMemberFilters() {
    state.memberFilters.search = (el.memberSearchInput.value || "").trim();
    state.memberFilters.role = el.memberRoleSelect.value || "";
    state.memberFilters.limit = Math.max(1, Math.min(200, Number(el.memberLimitInput.value || 50)));
  }

  function applyMemberSort(rows) {
    const list = Array.isArray(rows) ? rows.slice() : [];
    const sortBy = String(state.memberFilters.sortBy || "createdAt");
    const direction = String(state.memberFilters.sortDirection || "desc") === "asc" ? 1 : -1;
    return list.sort((a, b) => {
      let left = "";
      let right = "";
      if (sortBy === "createdAt") {
        left = Date.parse(a?.createdAt || a?.created_at || "") || 0;
        right = Date.parse(b?.createdAt || b?.created_at || "") || 0;
      } else {
        left = String(a?.[sortBy] || "").trim().toLowerCase();
        right = String(b?.[sortBy] || "").trim().toLowerCase();
      }
      if (left === right) return 0;
      return left > right ? direction : -direction;
    });
  }

  function syncMemberSortUi() {
    (el.memberSortButtons || []).forEach((button) => {
      const key = String(button.getAttribute("data-member-sort") || "");
      const active = key === String(state.memberFilters.sortBy || "");
      if (active) {
        button.setAttribute("data-sort-direction", state.memberFilters.sortDirection || "asc");
        button.setAttribute("aria-sort", state.memberFilters.sortDirection === "asc" ? "ascending" : "descending");
      } else {
        button.removeAttribute("data-sort-direction");
        button.setAttribute("aria-sort", "none");
      }
    });
  }

  function updateMemberPager() {
    const meta = state.memberMeta || { limit: 50, offset: 0, count: 0 };
    const limit = Math.max(1, Number(meta.limit || state.memberFilters.limit || 50));
    const offset = Math.max(0, Number(meta.offset || 0));
    const count = Math.max(0, Number(meta.count || 0));
    const page = Math.floor(offset / limit) + 1;
    const totalPages = Math.max(1, Math.ceil(count / limit));
    if (el.memberPageLabel) el.memberPageLabel.textContent = `${page} / ${totalPages}`;
    if (el.memberPrevBtn) el.memberPrevBtn.disabled = offset <= 0;
    if (el.memberNextBtn) el.memberNextBtn.disabled = offset + limit >= count;
  }

  function updateFinanceDonorPager() {
    const meta = state.financeDonorMeta || { limit: 12, offset: 0, count: 0 };
    const limit = Math.max(1, Number(meta.limit || 12));
    const offset = Math.max(0, Number(meta.offset || 0));
    const count = Math.max(0, Number(meta.count || 0));
    const start = count ? offset + 1 : 0;
    const end = Math.min(count, offset + limit);
    if (el.financeDonorPageLabel) {
      el.financeDonorPageLabel.textContent = count ? `${start}-${end} of ${count}` : "0 donors";
    }
    if (el.financeDonorPrevBtn) el.financeDonorPrevBtn.disabled = offset <= 0;
    if (el.financeDonorNextBtn) el.financeDonorNextBtn.disabled = offset + limit >= count;
  }

  async function refreshAll() {
    showInlineStatus("Refreshing portal data...", "info");
    state.currentTab = pathToTab(window.location.pathname);
    state.operationsChildrenHouseholdRouteMode = "unknown";
    await Promise.all([loadProfile(), loadChurch(), loadFunds()]);
    await loadPortalSettings();
    showInlineStatus("Portal refreshed.", "info");
    window.setTimeout(() => showInlineStatus(""), 1600);
  }

  async function onLogout(options = {}) {
    const reason = options?.reason || "";
    const silent = !!options?.silent;
    stopInactivityWatch();
    setToken("");
    state.profile = null;
    state.church = null;
    state.funds = [];
    state.totals = [];
    state.dashboardTransactions = [];
    state.txRows = [];
    state.members = [];
    state.memberRecordCache = {};
    state.selectedMemberId = "";
    state.growthSubscription = null;
    state.operationsView = "overview";
    state.operationsGroupId = "";
    state.operationsGroupRows = [];
    state.operationsChildrenHouseholdRouteMode = "unknown";
    state.statementFilters = { from: "", to: "", allStatuses: false };
    renderQrCard(null);
    syncChurchLifeViewUi();
    showAuth(true);
    showInlineStatus("");
    showAuthError("");
    if (reason) {
      toast(reason, "info", 4200);
    } else if (!silent) {
      toast("Signed out.", "info");
    }
  }

  async function bootstrapPortal() {
    state.currentTab = pathToTab(window.location.pathname);
    await Promise.all([loadProfile(), loadChurch()]);
    await loadPortalSettings();
  }

  async function onLoginSubmit(event) {
    event.preventDefault();
    showAuthError("");
    showAuthStatus("");
    const verifyingTwoFactor = !!state.authTwoFactor;
    setBusy(
      el.loginBtn,
      true,
      verifyingTwoFactor ? "Verifying..." : "Signing in...",
      verifyingTwoFactor ? "Verify code" : "Sign in"
    );

    try {
      let data = null;

      if (verifyingTwoFactor) {
        const challengeId = state.authTwoFactor?.challengeId || "";
        const code = String(el.twoFactorCodeInput?.value || "").trim();
        if (!challengeId) throw new Error("Two-factor challenge is missing. Please sign in again.");
        if (!code) throw new Error("Two-factor code is required.");
        data = await verifyAdminTwoFactor(challengeId, code);
      } else {
        const identifier = (el.identifierInput.value || "").trim();
        const password = el.passwordInput.value || "";
        if (!identifier || !password) throw new Error("Phone/email and password are required");

        data = await loginAdmin(identifier, password);
        if (data && data.requiresTwoFactor) {
          setAuthStep(data.twoFactor || {});
          showAuthError(`Verification code sent to ${data?.twoFactor?.emailMasked || "your email"}.`);
          toast("Enter your 6-digit sign-in code to continue.", "info");
          return;
        }
      }

      if (!data?.token) throw new Error("Sign-in failed");
      setToken(data.token);
      setAuthStep(null);
      showAuth(false);
      startInactivityWatch();
      showLoading(true);
      state.currentTab = "dashboard";
      state.operationsView = "overview";
      if (window.location.pathname !== TAB_PATHS.dashboard) {
        window.history.replaceState({ tab: "dashboard" }, "", TAB_PATHS.dashboard);
      }

      await bootstrapPortal();
      toast("Welcome back.", "success");
    } catch (err) {
      setToken("");
      showAuthStatus("");
      showAuthError(err.message || "Sign-in failed");
      toast(err.message || "Sign-in failed", "error");
    } finally {
      setBusy(
        el.loginBtn,
        false,
        state.authTwoFactor ? "Verifying..." : "Signing in...",
        state.authTwoFactor ? "Verify code" : "Sign in"
      );
      showLoading(false);
    }
  }

  function bindNavigation() {
    $$(".nav-link[data-tab]").forEach((node) => {
      node.addEventListener("click", () => {
        const tab = node.getAttribute("data-tab") || "dashboard";
        switchTab(tab, true, { resetOperationsView: tab === "operations" });
      });
    });
  }

  function bindEvents() {
    bindNavigation();
    const debouncedLoadMembers = debounce(async () => {
      try {
        readMemberFilters();
        state.memberMeta.offset = 0;
        await loadMembers();
      } catch (err) {
        toast(err.message || "Could not load members", "error");
      }
    }, 260);
    const debouncedLoadFinanceDonors = debounce(async () => {
      try {
        readFinanceDonorFilters();
        await loadFinanceDonors();
      } catch (err) {
        toast(err.message || "Could not load donors", "error");
      }
    }, 260);

    if (el.sidebarToggleBtn) {
      el.sidebarToggleBtn.addEventListener("click", () => {
        setSidebarOpen(!state.sidebarOpen);
      });
    }

    if (el.sidebarOverlay) {
      el.sidebarOverlay.addEventListener("click", () => setSidebarOpen(false));
    }

    window.addEventListener("resize", () => {
      setSidebarOpen(false);
    });

    document.addEventListener("keydown", (event) => {
      if (event.key === "Escape" && state.sidebarOpen) {
        setSidebarOpen(false);
      }
    });

    el.loginForm.addEventListener("submit", onLoginSubmit);
    if (el.forgotPasswordBtn) {
      el.forgotPasswordBtn.addEventListener("click", async () => {
        const fallbackIdentifier = String(el.identifierInput?.value || "").trim();
        const identifier = await promptAction({
          title: "Reset admin password",
          body: "Enter the email or phone number you use to sign in. We’ll send password reset instructions if the account exists.",
          label: "Phone or email",
          placeholder: "admin@church.org or 0712345678",
          value: fallbackIdentifier,
          okLabel: "Send reset",
          cancelLabel: "Cancel",
          okVariant: "primary",
          inputType: "text",
        });
        if (identifier === null) return;
        const normalized = String(identifier || "").trim();
        if (!normalized) {
          showAuthError("Enter your phone or email to reset your password.");
          return;
        }
        try {
          showAuthError("");
          showAuthStatus("Sending reset instructions...");
          await requestAdminPasswordReset(normalized);
          showAuthStatus("If the account exists, reset instructions have been sent.");
          toast("Password reset instructions sent.", "success");
        } catch (err) {
          showAuthStatus("");
          showAuthError(err.message || "Could not start password reset.");
        }
      });
    }
    if (el.twoFactorBackBtn) {
      el.twoFactorBackBtn.addEventListener("click", () => {
        setAuthStep(null);
        showAuthError("");
        showAuthStatus("");
      });
    }
    if (el.twoFactorResendBtn) {
      el.twoFactorResendBtn.addEventListener("click", async () => {
        const challengeId = state.authTwoFactor?.challengeId || "";
        if (!challengeId) {
          showAuthError("Two-factor challenge is missing. Please sign in again.");
          return;
        }
        setBusy(el.twoFactorResendBtn, true, "Sending...", "Resend code");
        try {
          showAuthError("");
          showAuthStatus("");
          const data = await resendAdminTwoFactor(challengeId);
          setAuthStep(data.twoFactor || {});
          showAuthStatus(`New verification code sent to ${data?.twoFactor?.emailMasked || "your email"}.`);
          toast("New verification code sent.", "success");
        } catch (err) {
          showAuthStatus("");
          showAuthError(err.message || "Could not resend verification code.");
          toast(err.message || "Could not resend verification code.", "error");
        } finally {
          setBusy(el.twoFactorResendBtn, false, "Sending...", "Resend code");
        }
      });
    }
    el.logoutBtn.addEventListener("click", onLogout);

    el.refreshBtn.addEventListener("click", async () => {
      try {
        setBusy(el.refreshBtn, true, "Refreshing...", "Refresh");
        await refreshAll();
      } catch (err) {
        showInlineStatus(err.message || "Refresh failed", "error");
        toast(err.message || "Refresh failed", "error");
      } finally {
        setBusy(el.refreshBtn, false, "Refreshing...", "Refresh");
      }
    });

    if (el.themeToggleBtn) {
      el.themeToggleBtn.classList.add("hidden");
      el.themeToggleBtn.setAttribute("hidden", "");
    }

    document.addEventListener("click", (event) => {
      const origin = event.target;
      if (!(origin instanceof Element)) return;
      const communicationsTrigger = origin.closest("[data-communications-entry]");
      if (communicationsTrigger) {
        const entry = String(communicationsTrigger.getAttribute("data-communications-entry") || "").trim();
        if (entry) {
          openCommunicationsEntry(entry);
          return;
        }
      }
      const homeCareTrigger = origin.closest("[data-home-care-action]");
      if (homeCareTrigger) {
        const action = String(homeCareTrigger.getAttribute("data-home-care-action") || "").trim();
      if (action) {
          openHomeCareFocusAction(action);
          return;
        }
      }
      const homeLaunchTrigger = origin.closest("[data-home-launch]");
      if (homeLaunchTrigger) {
        const target = String(homeLaunchTrigger.getAttribute("data-home-launch") || "").trim();
        if (target) {
          openHomeLaunch(target);
          return;
        }
      }
      const operationsTrigger = origin.closest("[data-operations-view]");
      if (operationsTrigger) {
        const view = String(operationsTrigger.getAttribute("data-operations-view") || "").trim();
        if (view) {
          setOperationsView(view);
          return;
        }
      }
      const trigger = origin.closest("[data-jump-tab]");
      if (!trigger) return;
      const tab = String(trigger.getAttribute("data-jump-tab") || "").trim();
      if (!tab) return;
      switchTab(tab, true, { resetOperationsView: tab === "operations" });
    });

    el.chartRangeSelect.addEventListener("change", async () => {
      state.chartDays = Number(el.chartRangeSelect.value || 14);
      try {
        await loadDashboard();
      } catch (err) {
        toast(err.message || "Could not refresh chart", "error");
      }
    });

    if (el.financeWeeksSelect) {
      el.financeWeeksSelect.addEventListener("change", async () => {
        state.financeWeeks = Math.max(4, Math.min(52, Number(el.financeWeeksSelect.value || 12)));
        try {
          await loadFinanceWorkspace();
        } catch (err) {
          toast(err.message || "Could not refresh finance overview", "error");
        }
      });
    }

    if (el.refreshFinanceBtn) {
      el.refreshFinanceBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshFinanceBtn, true, "Refreshing...", "Refresh finance");
          await loadFinanceWorkspace();
        } catch (err) {
          toast(err.message || "Could not refresh finance overview", "error");
        } finally {
          setBusy(el.refreshFinanceBtn, false, "Refreshing...", "Refresh finance");
        }
      });
    }

    if (el.connectPaystackBtn) {
      el.connectPaystackBtn.addEventListener("click", openPaystackSetupFromFinance);
    }

    if (el.verifyPaystackAccountBtn) {
      el.verifyPaystackAccountBtn.addEventListener("click", verifyPaystackAccountFromFinance);
    }

    if (el.savePaystackSubaccountBtn) {
      el.savePaystackSubaccountBtn.addEventListener("click", connectPaystackFromFinance);
    }

    if (el.disconnectPaystackBtn) {
      el.disconnectPaystackBtn.addEventListener("click", disconnectPaystackFromFinance);
    }

    if (el.recordManualDonationBtn) {
      el.recordManualDonationBtn.addEventListener("click", async () => {
        try {
          setBusy(el.recordManualDonationBtn, true, "Recording...", "Record donation");
          await recordManualDonation();
        } catch (err) {
          toast(err.message || "Could not record donation", "error");
        } finally {
          setBusy(el.recordManualDonationBtn, false, "Recording...", "Record donation");
        }
      });
    }

    if (el.recordExpenseBtn) {
      el.recordExpenseBtn.addEventListener("click", async () => {
        try {
          setBusy(el.recordExpenseBtn, true, "Recording...", "Record expense");
          await recordExpense();
        } catch (err) {
          toast(err.message || "Could not record expense", "error");
        } finally {
          setBusy(el.recordExpenseBtn, false, "Recording...", "Record expense");
        }
      });
    }

    if (el.importStatementBtn) {
      el.importStatementBtn.addEventListener("click", () => {
        if (!el.statementImportFileInput) {
          toast("Statement import is unavailable right now.", "error");
          return;
        }
        el.statementImportFileInput.value = "";
        el.statementImportFileInput.click();
      });
    }
    if (el.statementImportFileInput) {
      el.statementImportFileInput.addEventListener("change", async (event) => {
        const file = event?.target?.files?.[0] || null;
        if (!file) return;
        try {
          setBusy(el.importStatementBtn, true, "Importing...", "Import statement");
          await importStatementFile(file);
        } catch (err) {
          toast(err.message || "Could not import statement", "error", 5000);
        } finally {
          if (el.statementImportFileInput) el.statementImportFileInput.value = "";
          setBusy(el.importStatementBtn, false, "Importing...", "Import statement");
        }
      });
    }

    if (el.applyFinanceDonorFiltersBtn) {
      el.applyFinanceDonorFiltersBtn.addEventListener("click", async () => {
        try {
          setBusy(el.applyFinanceDonorFiltersBtn, true, "Refreshing...", "Refresh donors");
          readFinanceDonorFilters();
          await loadFinanceDonors();
        } catch (err) {
          toast(err.message || "Could not load donors", "error");
        } finally {
          setBusy(el.applyFinanceDonorFiltersBtn, false, "Refreshing...", "Refresh donors");
        }
      });
    }
    if (el.financeDonorSearchInput) {
      el.financeDonorSearchInput.addEventListener("input", () => {
        void debouncedLoadFinanceDonors();
      });
    }
    if (el.financeDonorSourceSelect) {
      el.financeDonorSourceSelect.addEventListener("change", () => {
        void debouncedLoadFinanceDonors();
      });
    }
    if (el.financeDonorPrevBtn) {
      el.financeDonorPrevBtn.addEventListener("click", async () => {
        if ((state.financeDonorMeta?.offset || 0) <= 0) return;
        try {
          state.financeDonorFilters.offset = Math.max(0, Number(state.financeDonorMeta.offset || 0) - Number(state.financeDonorMeta.limit || 12));
          await loadFinanceDonors();
        } catch (err) {
          toast(err.message || "Could not load previous donors", "error");
        }
      });
    }
    if (el.financeDonorNextBtn) {
      el.financeDonorNextBtn.addEventListener("click", async () => {
        const meta = state.financeDonorMeta || {};
        if (Number(meta.offset || 0) + Number(meta.limit || 12) >= Number(meta.count || 0)) return;
        try {
          state.financeDonorFilters.offset = Number(meta.offset || 0) + Number(meta.limit || 12);
          await loadFinanceDonors();
        } catch (err) {
          toast(err.message || "Could not load more donors", "error");
        }
      });
    }

    if (el.financeRecurringForm) {
      el.financeRecurringForm.addEventListener("submit", async (event) => {
        try {
          await submitFinanceRecurring(event);
        } catch (err) {
          if (err.status === 401) return; // apiRequest already triggered logout
          toast(err.message || "Could not start recurring giving", "error");
        }
      });
    }

    if (el.financeRecurringBody) {
      el.financeRecurringBody.addEventListener("click", (event) => {
        handleFinanceRecurringAction(event).catch((err) => toast(err.message || "Could not update recurring giving", "error"));
      });
    }

    if (el.openFinanceRecurringCheckoutBtn) {
      el.openFinanceRecurringCheckoutBtn.addEventListener("click", () => {
        openFinanceExternalUrl(
          state.financeRecurringResult?.checkoutUrl,
          "Checkout link is not available yet.",
          "Checkout link copied."
        ).catch((err) => toast(err.message || "Could not open checkout link", "error"));
      });
    }

    if (el.copyFinanceRecurringCheckoutBtn) {
      el.copyFinanceRecurringCheckoutBtn.addEventListener("click", () => {
        copyToClipboard(String(state.financeRecurringResult?.checkoutUrl || "").trim(), "Checkout link copied.");
      });
    }

    if (el.financeGivingLinkAmountTypeSelect) {
      el.financeGivingLinkAmountTypeSelect.addEventListener("change", syncFinanceGivingLinkAmountUi);
    }

    if (el.financeGivingLinkForm) {
      el.financeGivingLinkForm.addEventListener("submit", async (event) => {
        try {
          await submitFinanceGivingLink(event);
        } catch (err) {
          if (err.status === 401) return; // apiRequest already triggered logout
          toast(err.message || "Could not create giving link", "error");
        }
      });
    }

    if (el.openFinanceGivingLinkBtn) {
      el.openFinanceGivingLinkBtn.addEventListener("click", () => {
        openFinanceExternalUrl(
          state.financeGivingLinkResult?.shareUrl,
          "Giving link is not available yet.",
          "Giving link copied."
        ).catch((err) => toast(err.message || "Could not open giving link", "error"));
      });
    }

    if (el.copyFinanceGivingLinkBtn) {
      el.copyFinanceGivingLinkBtn.addEventListener("click", () => {
        copyToClipboard(String(state.financeGivingLinkResult?.shareUrl || "").trim(), "Giving link copied.");
      });
    }

    el.applyTxFiltersBtn.addEventListener("click", async () => {
      try {
        readTxFiltersFromInputs();
        state.txMeta.offset = 0;
        await loadTransactions();
      } catch (err) {
        toast(err.message || "Could not apply filters", "error");
      }
    });

    if (el.txRecordManualDonationBtn) {
      el.txRecordManualDonationBtn.addEventListener("click", async () => {
        try {
          setBusy(el.txRecordManualDonationBtn, true, "Recording...", "Record donation");
          await recordManualDonation();
        } catch (err) {
          toast(err.message || "Could not record donation", "error");
        } finally {
          setBusy(el.txRecordManualDonationBtn, false, "Recording...", "Record donation");
        }
      });
    }

    if (el.txRecordExpenseBtn) {
      el.txRecordExpenseBtn.addEventListener("click", async () => {
        try {
          setBusy(el.txRecordExpenseBtn, true, "Recording...", "Record expense");
          await recordExpense();
        } catch (err) {
          toast(err.message || "Could not record expense", "error");
        } finally {
          setBusy(el.txRecordExpenseBtn, false, "Recording...", "Record expense");
        }
      });
    }

    el.resetTxFiltersBtn.addEventListener("click", async () => {
      try {
        resetTransactionFilters();
        await loadTransactions();
      } catch (err) {
        toast(err.message || "Could not reset filters", "error");
      }
    });

    el.txPrevBtn.addEventListener("click", async () => {
      if (state.txMeta.offset <= 0) return;
      try {
        state.txMeta.offset = Math.max(0, state.txMeta.offset - state.txMeta.limit);
        await loadTransactions();
      } catch (err) {
        toast(err.message || "Failed loading previous page", "error");
      }
    });

    el.txNextBtn.addEventListener("click", async () => {
      if (state.txRows.length < state.txMeta.limit) return;
      try {
        state.txMeta.offset += state.txMeta.limit;
        await loadTransactions();
      } catch (err) {
        toast(err.message || "Failed loading next page", "error");
      }
    });

    el.exportTxBtn.addEventListener("click", async () => {
      try {
        setBusy(el.exportTxBtn, true, "Exporting...", "Export CSV");
        readTxFiltersFromInputs();
        await exportTransactions();
        toast("CSV download started.", "success");
      } catch (err) {
        toast(err.message || "CSV export failed", "error");
      } finally {
        setBusy(el.exportTxBtn, false, "Exporting...", "Export CSV");
      }
    });

    if (el.transactionsBody) {
      el.transactionsBody.addEventListener("click", onTransactionsAction);
    }

    if (el.loadStatementBtn) {
      el.loadStatementBtn.addEventListener("click", async () => {
        try {
          setBusy(el.loadStatementBtn, true, "Loading...", "Load statement");
          await loadStatementSummary();
        } catch (err) {
          toast(err.message || "Could not load statement", "error");
        } finally {
          setBusy(el.loadStatementBtn, false, "Loading...", "Load statement");
        }
      });
    }
    if (el.statementPresetBtns?.length) {
      el.statementPresetBtns.forEach((button) => {
        button.addEventListener("click", async () => {
          const preset = String(button.getAttribute("data-statement-preset") || "").trim();
          const today = new Date();
          const start = new Date(today);
          const end = new Date(today);
          if (preset === "this-month") {
            start.setDate(1);
          } else if (preset === "last-month") {
            start.setMonth(today.getMonth() - 1, 1);
            end.setMonth(today.getMonth(), 0);
          } else if (preset === "this-quarter") {
            start.setMonth(Math.floor(today.getMonth() / 3) * 3, 1);
          } else if (preset === "ytd") {
            start.setMonth(0, 1);
          } else if (preset === "last-year") {
            start.setFullYear(today.getFullYear() - 1, 0, 1);
            end.setFullYear(today.getFullYear() - 1, 11, 31);
          }
          if (el.statementFromInput) el.statementFromInput.value = isoDateFromDate(start);
          if (el.statementToInput) el.statementToInput.value = isoDateFromDate(end);
          try {
            await loadStatementSummary();
          } catch (err) {
            toast(err.message || "Could not load statement", "error");
          }
        });
      });
    }

    if (el.downloadStatementBtn) {
      el.downloadStatementBtn.addEventListener("click", async () => {
        try {
          setBusy(el.downloadStatementBtn, true, "Preparing...", "Download CSV");
          await downloadStatementCsv();
          toast("Statement download started.", "success");
        } catch (err) {
          toast(err.message || "Could not download statement", "error");
        } finally {
          setBusy(el.downloadStatementBtn, false, "Preparing...", "Download CSV");
        }
      });
    }

    if (el.openStatementPrintBtn) {
      el.openStatementPrintBtn.addEventListener("click", async () => {
        try {
          setBusy(el.openStatementPrintBtn, true, "Opening...", "Open printable (PDF)");
          await openStatementPrintView();
          toast("Printable statement opened. Use Print to save as PDF.", "success", 4200);
        } catch (err) {
          toast(err.message || "Could not open printable statement", "error");
        } finally {
          setBusy(el.openStatementPrintBtn, false, "Opening...", "Open printable (PDF)");
        }
      });
    }

    el.createFundForm.addEventListener("submit", onCreateFundSubmit);

    el.refreshFundsBtn.addEventListener("click", async () => {
      try {
        await loadFunds();
        toast("Funds refreshed.", "info");
      } catch (err) {
        toast(err.message || "Could not refresh funds", "error");
      }
    });

    el.fundsBody.addEventListener("click", onFundsAction);

    el.qrForm.addEventListener("submit", onGenerateQr);
    el.copyPayloadBtn.addEventListener("click", () => copyToClipboard(el.qrPayloadValue.value, "QR payload copied."));
    el.copyWebLinkBtn.addEventListener("click", () => copyToClipboard(el.qrWebLink.value, "Web link copied."));
    el.shareQrBtn.addEventListener("click", shareQrLink);

    el.applyMemberFiltersBtn.addEventListener("click", async () => {
      try {
        readMemberFilters();
        state.memberMeta.offset = 0;
        await loadMembers();
      } catch (err) {
        toast(err.message || "Could not load members", "error");
      }
    });

    el.refreshMembersBtn.addEventListener("click", async () => {
      try {
        await loadMembers();
      } catch (err) {
        toast(err.message || "Could not refresh members", "error");
      }
    });
    if (el.memberSearchInput) {
      el.memberSearchInput.addEventListener("input", () => {
        void debouncedLoadMembers();
      });
    }
    if (el.memberRoleSelect) {
      el.memberRoleSelect.addEventListener("change", () => {
        void debouncedLoadMembers();
      });
    }
    if (el.memberPrevBtn) {
      el.memberPrevBtn.addEventListener("click", async () => {
        if ((state.memberMeta?.offset || 0) <= 0) return;
        try {
          state.memberMeta.offset = Math.max(0, Number(state.memberMeta.offset || 0) - Number(state.memberMeta.limit || state.memberFilters.limit || 50));
          await loadMembers();
        } catch (err) {
          toast(err.message || "Could not load previous members", "error");
        }
      });
    }
    if (el.memberNextBtn) {
      el.memberNextBtn.addEventListener("click", async () => {
        const meta = state.memberMeta || {};
        if (Number(meta.offset || 0) + Number(meta.limit || state.memberFilters.limit || 50) >= Number(meta.count || 0)) return;
        try {
          state.memberMeta.offset = Number(meta.offset || 0) + Number(meta.limit || state.memberFilters.limit || 50);
          await loadMembers();
        } catch (err) {
          toast(err.message || "Could not load more members", "error");
        }
      });
    }
    if (el.memberSortButtons?.length) {
      el.memberSortButtons.forEach((button) => {
        button.addEventListener("click", async () => {
          const nextSort = String(button.getAttribute("data-member-sort") || "").trim();
          if (!nextSort) return;
          if (state.memberFilters.sortBy === nextSort) {
            state.memberFilters.sortDirection = state.memberFilters.sortDirection === "asc" ? "desc" : "asc";
          } else {
            state.memberFilters.sortBy = nextSort;
            state.memberFilters.sortDirection = nextSort === "createdAt" ? "desc" : "asc";
          }
          state.memberMeta.offset = 0;
          try {
            await loadMembers();
          } catch (err) {
            toast(err.message || "Could not sort members", "error");
          }
        });
      });
    }
    if (el.exportMembersBtn) {
      el.exportMembersBtn.addEventListener("click", async () => {
        try {
          setBusy(el.exportMembersBtn, true, "Exporting...", "Export CSV");
          readMemberFilters();
          await exportMembers();
          toast("Members export started.", "success");
        } catch (err) {
          toast(err.message || "Could not export members", "error");
        } finally {
          setBusy(el.exportMembersBtn, false, "Exporting...", "Export CSV");
        }
      });
    }

    if (el.membersBody) {
      const selectMemberFromRow = (rowEl) => {
        const memberId = String(rowEl?.getAttribute("data-member-id") || "").trim();
        if (!memberId) return;
        state.selectedMemberId = memberId;
        updateMemberRowSelection();
        openMemberRecordDialog();
        void syncSelectedMemberDetail();
      };

      el.membersBody.addEventListener("click", (event) => {
        const target = event.target;
        if (!(target instanceof Element)) return;
        const row = target.closest("tr[data-member-id]");
        if (!row) return;
        if (target.closest("[data-member-detail-action]")) {
          selectMemberFromRow(row);
          return;
        }
        if (target.closest("select, button, a, input, label")) return;
        selectMemberFromRow(row);
      });

      el.membersBody.addEventListener("keydown", (event) => {
        const target = event.target;
        if (!(target instanceof Element)) return;
        if (target.closest("select, button, a, input, label")) return;
        const row = target.closest("tr[data-member-id]");
        if (!row) return;
        if (event.key !== "Enter" && event.key !== " ") return;
        event.preventDefault();
        selectMemberFromRow(row);
      });
    }

    if (el.memberRecordCloseBtn) {
      el.memberRecordCloseBtn.addEventListener("click", () => {
        closeMemberRecordDialog();
      });
    }

    if (el.memberDetailBody) {
      el.memberDetailBody.addEventListener("click", (event) => {
        const target = event.target;
        if (!(target instanceof Element)) return;
        const trigger = target.closest("[data-member-children-action]");
        if (!trigger) return;
        const action = String(trigger.getAttribute("data-member-children-action") || "").trim();
        if (action === "open") {
          openSelectedMemberChildrenWorkspace();
        }
      });
      el.memberDetailBody.addEventListener("submit", (event) => {
        const target = event.target;
        if (!(target instanceof HTMLFormElement)) return;
        if (!target.matches("[data-member-record-form='true']")) return;
        event.preventDefault();
        void submitSelectedMemberDetailForm(target);
      });
    }

    if (el.refreshOperationsBtn) {
      el.refreshOperationsBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshOperationsBtn, true, "Refreshing...", "Refresh");
          await loadOperationsWorkspace();
        } catch (err) {
          toast(err.message || "Could not refresh Church Life", "error");
        } finally {
          setBusy(el.refreshOperationsBtn, false, "Refreshing...", "Refresh");
        }
      });
    }

    if (el.refreshOperationsAttendanceBtn) {
      el.refreshOperationsAttendanceBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshOperationsAttendanceBtn, true, "Refreshing...", "Reload attendance");
          await loadOperationsWorkspace({ view: "attendance" });
        } catch (err) {
          toast(err?.message || "Could not reload attendance.", "error");
        } finally {
          setBusy(el.refreshOperationsAttendanceBtn, false, "Refreshing...", "Reload attendance");
        }
      });
    }

    if (el.operationsAttendanceForm) {
      el.operationsAttendanceForm.addEventListener("submit", (event) => {
        submitOperationsAttendance(event).catch((err) => toast(err?.message || "Could not save attendance.", "error"));
      });
    }

    if (el.operationsAttendanceServiceSelect) {
      el.operationsAttendanceServiceSelect.addEventListener("change", () => {
        syncOperationsAttendanceFromService({ forceDate: true });
      });
    }

    [el.operationsAttendanceAdultsInput, el.operationsAttendanceYouthInput, el.operationsAttendanceChildrenInput].forEach((input) => {
      if (!input) return;
      input.addEventListener("input", () => {
        syncOperationsAttendanceTotalFromBreakdown();
      });
    });

    if (el.refreshOperationsEventsBtn) {
      el.refreshOperationsEventsBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshOperationsEventsBtn, true, "Refreshing...", "Reload events");
          await loadOperationsWorkspace({ view: "events" });
        } catch (err) {
          toast(err?.message || "Could not reload events.", "error");
        } finally {
          setBusy(el.refreshOperationsEventsBtn, false, "Refreshing...", "Reload events");
        }
      });
    }

    if (el.operationsInsightsCareBtn) {
      el.operationsInsightsCareBtn.addEventListener("click", () => {
        void runOperationsOverviewAction("care");
      });
    }

    if (el.operationsInsightsCommsBtn) {
      el.operationsInsightsCommsBtn.addEventListener("click", () => {
        void runOperationsOverviewAction("comms", { entry: "visitors" });
      });
    }

    if (el.operationsPrayerCareBtn) {
      el.operationsPrayerCareBtn.addEventListener("click", () => {
        void runOperationsOverviewAction("care");
      });
    }

    if (el.operationsPrayerListBtn) {
      el.operationsPrayerListBtn.addEventListener("click", () => {
        scrollToOperationsSection("operationsPrayerTableCard");
      });
    }

    if (el.copyChurchGivingLinkBtn) {
      el.copyChurchGivingLinkBtn.addEventListener("click", () => {
        copyToClipboard(String(el.churchGivingLinkInput?.value || "").trim(), "Giving link copied.");
      });
    }

    if (el.openChurchGivingLinkBtn) {
      el.openChurchGivingLinkBtn.addEventListener("click", () => {
        openFinanceExternalUrl(String(el.churchGivingLinkInput?.value || "").trim(), "Giving link is not ready yet.", "Giving link copied.")
          .catch((err) => toast(err.message || "Could not open giving link", "error"));
      });
    }

    if (el.operationsEventResetBtn) {
      el.operationsEventResetBtn.addEventListener("click", () => {
        resetOperationsEventForm();
      });
    }

    if (el.operationsServiceResetBtn) {
      el.operationsServiceResetBtn.addEventListener("click", () => {
        resetOperationsServiceForm();
      });
    }

    if (el.operationsServiceDialogCloseBtn) {
      el.operationsServiceDialogCloseBtn.addEventListener("click", () => {
        closeOperationsServiceDialog();
      });
    }

    if (el.operationsServiceForm) {
      el.operationsServiceForm.addEventListener("submit", (event) => {
        submitOperationsService(event).catch((err) => toast(err?.message || "Could not save service.", "error"));
      });
    }

    [el.operationsServiceNameInput, el.operationsServiceStatusSelect].forEach((node) => {
      if (!node) return;
      node.addEventListener("input", () => {
        syncOperationsServiceSubmitUi();
      });
      node.addEventListener("change", () => {
        syncOperationsServiceSubmitUi();
      });
    });

    if (el.openOperationsEventDialogBtn) {
      el.openOperationsEventDialogBtn.addEventListener("click", () => {
        openOperationsEventCreateDialog();
      });
    }

    if (el.openOperationsEventLaunchBtn) {
      el.openOperationsEventLaunchBtn.addEventListener("click", () => {
        openOperationsEventCreateDialog();
      });
    }

    if (el.operationsEventsTableBtn) {
      el.operationsEventsTableBtn.addEventListener("click", () => {
        scrollToOperationsSection("operationsEventsTableCard");
      });
    }

    if (el.operationsEventsDeskBtn) {
      el.operationsEventsDeskBtn.addEventListener("click", () => {
        const todayIso = isoTodayLocal();
        const deskRow =
          state.operationsEventRows.find((row) => {
            if (normalizeOperationsEventStatus(row?.status) !== "PUBLISHED") return false;
            return String(row?.endsAt || row?.startsAt || "") >= todayIso;
          }) || null;
        const eventId = String(deskRow?.id || "").trim();
        if (!eventId) {
          toast("No published event is ready for the event desk right now.", "error");
          return;
        }
        void openOperationsCheckInDesk({ mode: "event", eventId }).catch((err) =>
          toast(err?.message || "Could not open event desk.", "error")
        );
      });
    }

    if (el.operationsEventDialogCloseBtn) {
      el.operationsEventDialogCloseBtn.addEventListener("click", () => {
        closeOperationsEventDialog();
      });
    }

    if (el.operationsEventForm) {
      el.operationsEventForm.addEventListener("submit", (event) => {
        submitOperationsEvent(event).catch((err) => toast(err?.message || "Could not save event.", "error"));
      });
    }

    if (el.operationsEventPosterFileInput) {
      el.operationsEventPosterFileInput.addEventListener("change", () => {
        void handleOperationsEventPosterFileChange();
      });
    }

    if (el.operationsEventPosterClearBtn) {
      el.operationsEventPosterClearBtn.addEventListener("click", () => {
        clearOperationsEventPosterUpload();
      });
    }

    if (el.operationsEventPosterUrlInput) {
      el.operationsEventPosterUrlInput.addEventListener("input", () => {
        syncOperationsEventSubmitUi();
      });
    }

    if (el.operationsEventTitleInput) {
      el.operationsEventTitleInput.addEventListener("input", () => {
        setOperationsEventEditorState({ title: String(el.operationsEventTitleInput.value || "").trim() });
        syncOperationsEventSubmitUi();
      });
    }

    if (el.operationsEventStatusSelect) {
      el.operationsEventStatusSelect.addEventListener("change", () => {
        setOperationsEventEditorState({ status: normalizeOperationsEventStatus(el.operationsEventStatusSelect.value) });
        syncOperationsEventSubmitUi();
      });
    }

    if (el.operationsEventIsTicketedInput) {
      el.operationsEventIsTicketedInput.addEventListener("change", () => {
        setOperationsEventEditorState({ isTicketed: el.operationsEventIsTicketedInput.checked === true });
        syncOperationsEventSubmitUi();
      });
    }

    if (el.operationsEventShareBtn) {
      el.operationsEventShareBtn.addEventListener("click", () => {
        void shareOperationsEventPublicLink().catch((err) => toast(err?.message || "Could not share the public event link.", "error"));
      });
    }

    if (el.operationsEventCopyLinkBtn) {
      el.operationsEventCopyLinkBtn.addEventListener("click", () => {
        void shareOperationsEventPublicLink({}, { copyOnly: true }).catch((err) =>
          toast(err?.message || "Could not copy the public event link.", "error")
        );
      });
    }

    if (el.operationsVolunteersSchedulesBtn) {
      el.operationsVolunteersSchedulesBtn.addEventListener("click", () => {
        const schedulesView = document.getElementById("operationsViewSchedules");
        if (!schedulesView) return;
        schedulesView.scrollIntoView({ behavior: "smooth", block: "start" });
      });
    }

    if (el.operationsVolunteersRunSheetBtn) {
      el.operationsVolunteersRunSheetBtn.addEventListener("click", () => {
        scrollToOperationsSection("operationsVolunteersRunSheetSection");
      });
    }

    if (el.operationsVolunteersSetupBtn) {
      el.operationsVolunteersSetupBtn.addEventListener("click", () => {
        scrollToOperationsSection("operationsVolunteersSetupSection");
      });
    }

    if (el.operationsVolunteersReviewsBtn) {
      el.operationsVolunteersReviewsBtn.addEventListener("click", () => {
        scrollToOperationsSection("operationsVolunteersReviewsSection");
      });
    }

    if (el.createFollowupBtn) {
      el.createFollowupBtn.addEventListener("click", () => {
        if (isCommunicationsTab()) {
          createFollowupFromPrompt().catch((err) => toast(err?.message || "Could not create follow-up.", "error"));
          return;
        }
        openOperationsFollowupCreateTools();
      });
    }

    if (el.operationsFollowupCreateForm) {
      el.operationsFollowupCreateForm.addEventListener("submit", (event) => {
        submitOperationsFollowupCreateForm(event).catch((err) => toast(err?.message || "Could not create care case.", "error"));
      });
    }

    if (el.runAutoFollowupsBtn) {
      el.runAutoFollowupsBtn.addEventListener("click", async () => {
        if (!isCommunicationsTab()) {
          state.communicationsEntry = "visitors";
          state.operationsView = communicationsEntryView("visitors");
          switchTab("communications", true);
          return;
        }
        try {
          setBusy(el.runAutoFollowupsBtn, true, "Running...", "Run auto follow-ups");
          await runAutoFollowups();
        } catch (err) {
          toast(err?.message || "Could not run auto follow-ups.", "error");
        } finally {
          setBusy(el.runAutoFollowupsBtn, false, "Running...", "Run auto follow-ups");
        }
      });
    }

    if (el.operationsFollowupsBody) {
      el.operationsFollowupsBody.addEventListener("click", (event) => {
        const target = event.target;
        if (!(target instanceof Element)) return;
        const row = target.closest("tr[data-followup-id]");
        if (!row) return;
        state.operationsFollowupLastClosedRecord = null;
        state.operationsFollowupSelectedId = String(row.getAttribute("data-followup-id") || "").trim();
        updateOperationsFollowupRowSelection();
        if (el.operationsFollowupsAdvancedDetails) el.operationsFollowupsAdvancedDetails.open = true;
        void syncOperationsFollowupDetail();
      });
      el.operationsFollowupsBody.addEventListener("keydown", (event) => {
        const target = event.target;
        if (!(target instanceof Element)) return;
        const row = target.closest("tr[data-followup-id]");
        if (!row) return;
        if (event.key !== "Enter" && event.key !== " ") return;
        event.preventDefault();
        state.operationsFollowupLastClosedRecord = null;
        state.operationsFollowupSelectedId = String(row.getAttribute("data-followup-id") || "").trim();
        updateOperationsFollowupRowSelection();
        if (el.operationsFollowupsAdvancedDetails) el.operationsFollowupsAdvancedDetails.open = true;
        void syncOperationsFollowupDetail();
      });
    }

    if (el.operationsFollowupMembersBody) {
      el.operationsFollowupMembersBody.addEventListener("click", (event) => {
        const target = event.target;
        if (!(target instanceof Element)) return;
        const row = target.closest("tr[data-followup-member-key]");
        if (!row) return;
        const memberKey = String(row.getAttribute("data-followup-member-key") || "").trim();
        const nextIndex = state.operationsFollowupRows.findIndex((item) => followupMemberKey(item) === memberKey);
        const nextRow = nextIndex >= 0 ? state.operationsFollowupRows[nextIndex] : null;
        if (!nextRow) return;
        state.operationsFollowupLastClosedRecord = null;
        state.operationsFollowupPage = Math.floor(nextIndex / 12) + 1;
        state.operationsFollowupSelectedId = String(nextRow.id || "").trim();
        rerenderOperationsFollowupsFromState();
        updateOperationsFollowupMemberSelection();
        if (el.operationsFollowupsAdvancedDetails) el.operationsFollowupsAdvancedDetails.open = true;
        void syncOperationsFollowupDetail();
      });
      el.operationsFollowupMembersBody.addEventListener("keydown", (event) => {
        const target = event.target;
        if (!(target instanceof Element)) return;
        const row = target.closest("tr[data-followup-member-key]");
        if (!row) return;
        if (event.key !== "Enter" && event.key !== " ") return;
        event.preventDefault();
        const memberKey = String(row.getAttribute("data-followup-member-key") || "").trim();
        const nextIndex = state.operationsFollowupRows.findIndex((item) => followupMemberKey(item) === memberKey);
        const nextRow = nextIndex >= 0 ? state.operationsFollowupRows[nextIndex] : null;
        if (!nextRow) return;
        state.operationsFollowupLastClosedRecord = null;
        state.operationsFollowupPage = Math.floor(nextIndex / 12) + 1;
        state.operationsFollowupSelectedId = String(nextRow.id || "").trim();
        rerenderOperationsFollowupsFromState();
        updateOperationsFollowupMemberSelection();
        if (el.operationsFollowupsAdvancedDetails) el.operationsFollowupsAdvancedDetails.open = true;
        void syncOperationsFollowupDetail();
      });
    }

    if (el.operationsFollowupsPrevBtn) {
      el.operationsFollowupsPrevBtn.addEventListener("click", () => {
        if (state.operationsFollowupPage <= 1) return;
        state.operationsFollowupPage -= 1;
        rerenderOperationsFollowupsFromState();
      });
    }

    if (el.operationsFollowupsNextBtn) {
      el.operationsFollowupsNextBtn.addEventListener("click", () => {
        state.operationsFollowupPage += 1;
        rerenderOperationsFollowupsFromState();
      });
    }

    if (el.operationsFollowupFilterOpenBtn) {
      el.operationsFollowupFilterOpenBtn.addEventListener("click", () => {
        setOperationsFollowupFilter("OPEN");
      });
    }

    if (el.operationsFollowupFilterClosedBtn) {
      el.operationsFollowupFilterClosedBtn.addEventListener("click", () => {
        setOperationsFollowupFilter("CLOSED");
      });
    }

    if (el.operationsFollowupFilterAllBtn) {
      el.operationsFollowupFilterAllBtn.addEventListener("click", () => {
        setOperationsFollowupFilter("ALL");
      });
    }

    if (el.operationsFollowupOpenPeopleBtn) {
      el.operationsFollowupOpenPeopleBtn.addEventListener("click", () => {
        openSelectedFollowupInPeople().catch((err) => toast(err?.message || "Could not open People.", "error"));
      });
    }

    if (el.operationsFollowupCloseBtn) {
      el.operationsFollowupCloseBtn.addEventListener("click", () => {
        closeSelectedFollowup().catch((err) => toast(err?.message || "Could not close care case.", "error"));
      });
    }

    if (el.sendBroadcastBtn) {
      el.sendBroadcastBtn.addEventListener("click", () => {
        openBroadcastComposer().catch((err) => toast(err?.message || "Could not open broadcast composer.", "error"));
      });
    }

    if (el.operationsBroadcastLibraryBtn) {
      el.operationsBroadcastLibraryBtn.addEventListener("click", () => {
        scrollToOperationsSection("communicationsMessagingCard");
      });
    }

    if (el.operationsBroadcastAudienceCreateBtn) {
      el.operationsBroadcastAudienceCreateBtn.addEventListener("click", () => {
        openAudienceComposer().catch((err) => toast(err?.message || "Could not open audience form.", "error"));
      });
    }

    if (el.operationsBroadcastTemplateCreateBtn) {
      el.operationsBroadcastTemplateCreateBtn.addEventListener("click", () => {
        openTemplateComposer().catch((err) => toast(err?.message || "Could not open template form.", "error"));
      });
    }

    if (el.communicationsBroadcastDialogCloseBtn) {
      el.communicationsBroadcastDialogCloseBtn.addEventListener("click", closeBroadcastComposer);
    }
    if (el.communicationsBroadcastCancelBtn) {
      el.communicationsBroadcastCancelBtn.addEventListener("click", closeBroadcastComposer);
    }
    if (el.communicationsBroadcastForm) {
      el.communicationsBroadcastForm.addEventListener("submit", (event) => {
        submitBroadcastComposer(event).catch((err) => toast(err?.message || "Could not send broadcast.", "error"));
      });
    }
    if (el.communicationsBroadcastSegmentKeySelect) {
      el.communicationsBroadcastSegmentKeySelect.addEventListener("change", syncBroadcastTagVisibility);
    }
    if (el.communicationsBroadcastAudienceSelect) {
      el.communicationsBroadcastAudienceSelect.addEventListener("change", () => {
        const selected = el.communicationsBroadcastAudienceSelect.selectedOptions?.[0];
        if (!selected) return;
        if (selected.value) {
          if (el.communicationsBroadcastSegmentKeySelect) el.communicationsBroadcastSegmentKeySelect.value = selected.dataset.segmentKey || "ALL_MEMBERS";
          if (el.communicationsBroadcastSegmentTagInput) el.communicationsBroadcastSegmentTagInput.value = selected.dataset.segmentTag || "";
          syncBroadcastTagVisibility();
        }
      });
    }
    if (el.communicationsBroadcastTemplateSelect) {
      el.communicationsBroadcastTemplateSelect.addEventListener("change", () => {
        const selected = el.communicationsBroadcastTemplateSelect.selectedOptions?.[0];
        if (!selected) return;
        if (selected.value) {
          if (el.communicationsBroadcastTitleInput && !String(el.communicationsBroadcastTitleInput.value || "").trim()) {
            el.communicationsBroadcastTitleInput.value = selected.dataset.title || "";
          }
          if (el.communicationsBroadcastBodyInput && !String(el.communicationsBroadcastBodyInput.value || "").trim()) {
            el.communicationsBroadcastBodyInput.value = selected.dataset.body || "";
          }
          if (el.communicationsBroadcastSegmentKeySelect) el.communicationsBroadcastSegmentKeySelect.value = selected.dataset.segmentKey || "ALL_MEMBERS";
          if (el.communicationsBroadcastSegmentTagInput) el.communicationsBroadcastSegmentTagInput.value = selected.dataset.segmentTag || "";
          syncBroadcastTagVisibility();
        }
      });
    }

    if (el.communicationsAudienceDialogCloseBtn) {
      el.communicationsAudienceDialogCloseBtn.addEventListener("click", closeAudienceComposer);
    }
    if (el.communicationsAudienceCancelBtn) {
      el.communicationsAudienceCancelBtn.addEventListener("click", closeAudienceComposer);
    }
    if (el.communicationsAudienceForm) {
      el.communicationsAudienceForm.addEventListener("submit", (event) => {
        submitAudienceComposer(event).catch((err) => toast(err?.message || "Could not save audience.", "error"));
      });
    }
    if (el.communicationsAudienceSegmentKeySelect) {
      el.communicationsAudienceSegmentKeySelect.addEventListener("change", syncAudienceTagVisibility);
    }

    if (el.communicationsTemplateDialogCloseBtn) {
      el.communicationsTemplateDialogCloseBtn.addEventListener("click", closeTemplateComposer);
    }
    if (el.communicationsTemplateCancelBtn) {
      el.communicationsTemplateCancelBtn.addEventListener("click", closeTemplateComposer);
    }
    if (el.communicationsTemplateForm) {
      el.communicationsTemplateForm.addEventListener("submit", (event) => {
        submitTemplateComposer(event).catch((err) => toast(err?.message || "Could not save template.", "error"));
      });
    }
    if (el.communicationsTemplateSegmentKeySelect) {
      el.communicationsTemplateSegmentKeySelect.addEventListener("change", syncTemplateTagVisibility);
    }

    if (el.operationsGroupDialogCloseBtn) {
      el.operationsGroupDialogCloseBtn.addEventListener("click", () => {
        closeOperationsGroupDialog();
      });
    }

    if (el.operationsGroupResetBtn) {
      el.operationsGroupResetBtn.addEventListener("click", () => {
        resetOperationsGroupForm();
      });
    }

    if (el.operationsGroupForm) {
      el.operationsGroupForm.addEventListener("submit", (event) => {
        submitOperationsGroup(event).catch((err) => toast(err?.message || "Could not save group.", "error"));
      });
    }

    [el.operationsGroupNameInput, el.operationsGroupTypeSelect].forEach((node) => {
      if (!node) return;
      node.addEventListener("input", () => {
        syncOperationsGroupSubmitUi();
      });
      node.addEventListener("change", () => {
        syncOperationsGroupSubmitUi();
      });
    });

    if (el.createGroupBtn) {
      el.createGroupBtn.addEventListener("click", () => {
        openOperationsGroupCreateDialog();
      });
    }

    if (el.operationsGroupToggleBtn) {
      el.operationsGroupToggleBtn.addEventListener("click", () => {
        if (!state.operationsGroupId) return;
        void toggleGroupActive(state.operationsGroupId).catch((err) => toast(err?.message || "Could not update group.", "error"));
      });
    }

    [
      el.operationsOverviewPrimaryBtn,
      el.operationsOverviewSecondaryBtn,
      el.operationsOverviewServicesBtn,
      el.operationsOverviewKidsBtn,
      el.operationsOverviewCareBtn,
      el.operationsOverviewCommsBtn,
    ].forEach((button) => {
      if (!button) return;
      button.addEventListener("click", () => {
        void runOperationsOverviewAction(button.dataset.action, {
          serviceId: button.dataset.serviceId,
          entry: button.dataset.entry,
        }).catch((err) => toast(err?.message || "Could not open that Church Life action.", "error"));
      });
    });

    if (el.createServiceBtn) {
      el.createServiceBtn.addEventListener("click", () => {
        openOperationsServiceCreateDialog();
      });
    }

    if (el.operationsCheckinDeskCard) {
      el.operationsCheckinDeskCard.addEventListener("click", (event) => {
        const origin = event.target;
        if (!(origin instanceof Element)) return;
        const modeButton = origin.closest("button[data-checkin-desk-mode]");
        if (modeButton) {
          const mode = normalizeCheckInDeskMode(modeButton.getAttribute("data-checkin-desk-mode"));
          state.operationsDesk.mode = mode;
          renderOperationsDeskUi();
          if (mode === "event") {
            void loadOperationsDeskEvents().catch((err) => toast(err?.message || "Could not load events.", "error"));
          }
          if (mode === "kids") {
            void loadOperationsDeskKidsCheckIns(state.operationsDesk.serviceId).catch((err) =>
              toast(err?.message || "Could not load children check-ins.", "error")
            );
          }
          focusOperationsDesk(mode);
          return;
        }

        const doorModeButton = origin.closest("button[data-checkin-door-mode]");
        if (doorModeButton) {
          state.operationsDesk.doorMode = normalizeCheckInDoorMode(doorModeButton.getAttribute("data-checkin-door-mode"));
          renderOperationsDeskUi();
          focusOperationsDesk("door");
          return;
        }

        const kidsActionButton = origin.closest("button[data-checkin-kids-action]");
        if (kidsActionButton) {
          state.operationsDesk.kidsAction = normalizeCheckInKidsAction(kidsActionButton.getAttribute("data-checkin-kids-action"));
          renderOperationsDeskUi();
          if (state.operationsDesk.kidsAction === "pickup") {
            void loadOperationsDeskKidsCheckIns(state.operationsDesk.serviceId).catch((err) =>
              toast(err?.message || "Could not load children check-ins.", "error")
            );
          }
          focusOperationsDesk("kids");
          return;
        }
      });
    }

    if (el.operationsDeskResetBtn) {
      el.operationsDeskResetBtn.addEventListener("click", () => {
        resetOperationsDeskState();
      });
    }

    if (el.operationsDeskServiceSelect) {
      el.operationsDeskServiceSelect.addEventListener("change", () => {
        state.operationsDesk.serviceId = String(el.operationsDeskServiceSelect.value || "").trim();
        renderOperationsDeskUi();
        void loadOperationsDeskLiveData(state.operationsDesk.serviceId).catch((err) =>
          toast(err?.message || "Could not load live attendance.", "error")
        );
        if (normalizeCheckInDeskMode(state.operationsDesk.mode) === "kids") {
          void loadOperationsDeskKidsCheckIns(state.operationsDesk.serviceId).catch((err) =>
            toast(err?.message || "Could not load children check-ins.", "error")
          );
        }
      });
    }

    if (el.operationsServicesModeSelect) {
      el.operationsServicesModeSelect.addEventListener("change", () => {
        applyOperationsServicesDeskModeValue(el.operationsServicesModeSelect.value);
        renderOperationsDeskUi();
        const mode = normalizeCheckInDeskMode(state.operationsDesk.mode);
        if (mode === "event") {
          void loadOperationsDeskEvents().catch((err) => toast(err?.message || "Could not load events.", "error"));
        }
        if (mode === "kids") {
          void loadOperationsDeskKidsCheckIns(state.operationsDesk.serviceId).catch((err) =>
            toast(err?.message || "Could not load children check-ins.", "error")
          );
        }
      });
    }

    if (el.operationsServicesDeskOpenBtn) {
      el.operationsServicesDeskOpenBtn.addEventListener("click", () => {
        if (el.operationsServicesAdvancedDetails) {
          el.operationsServicesAdvancedDetails.open = true;
        }
        void openOperationsCheckInDesk({
          mode: normalizeCheckInDeskMode(state.operationsDesk.mode),
          doorMode: normalizeCheckInDoorMode(state.operationsDesk.doorMode),
          kidsAction: normalizeCheckInKidsAction(state.operationsDesk.kidsAction),
          eventId: String(state.operationsDesk.eventId || "").trim(),
          serviceId: String(state.operationsDesk.serviceId || "").trim(),
        }).catch((err) => toast(err?.message || "Could not open check-in desk.", "error"));
      });
    }

    if (el.operationsDeskLiveRefreshBtn) {
      el.operationsDeskLiveRefreshBtn.addEventListener("click", () => {
        void loadOperationsDeskLiveData(state.operationsDesk.serviceId).catch((err) =>
          toast(err?.message || "Could not load live attendance.", "error")
        );
      });
    }

    if (el.operationsDeskEventRefreshBtn) {
      el.operationsDeskEventRefreshBtn.addEventListener("click", () => {
        void loadOperationsDeskEvents().catch((err) => toast(err?.message || "Could not load events.", "error"));
      });
    }

    if (el.operationsDeskEventSelect) {
      el.operationsDeskEventSelect.addEventListener("change", () => {
        state.operationsDesk.eventId = String(el.operationsDeskEventSelect.value || "").trim();
        renderOperationsDeskUi();
      });
    }

    if (el.operationsDeskKidsSourceSelect) {
      el.operationsDeskKidsSourceSelect.addEventListener("change", () => {
        state.operationsDesk.kidsRosterSource = String(el.operationsDeskKidsSourceSelect.value || "HOUSEHOLD").trim().toUpperCase();
        if (state.operationsDesk.kidsRosterSource === "WALK_IN") {
          state.operationsDesk.kidsRosterParentRef = "";
        }
        void loadOperationsDeskKidsRoster({
          parentRef: state.operationsDesk.kidsRosterParentRef,
          source: state.operationsDesk.kidsRosterSource,
        }).catch((err) => toast(err?.message || "Could not load children roster.", "error"));
      });
    }

    if (el.operationsDeskKidsLookupBtn) {
      el.operationsDeskKidsLookupBtn.addEventListener("click", () => {
        state.operationsDesk.kidsRosterParentRef = String(el.operationsDeskKidsParentRefInput?.value || "").trim();
        void loadOperationsDeskKidsRoster({
          parentRef: state.operationsDesk.kidsRosterParentRef,
          source: state.operationsDesk.kidsRosterSource,
        }).catch((err) => toast(err?.message || "Could not load children roster.", "error"));
      });
    }

    if (el.operationsDeskKidsChildSelect) {
      el.operationsDeskKidsChildSelect.addEventListener("change", () => {
        state.operationsDesk.kidsSelectedChildKey = String(el.operationsDeskKidsChildSelect.value || "").trim();
        const selectedChild = currentOperationsDeskChildRow();
        if (selectedChild && String(selectedChild?.source || "").trim().toUpperCase() === "WALK_IN") {
          fillOperationsDeskKidsWalkInFields(selectedChild);
        } else if (selectedChild) {
          if (el.operationsDeskKidsChildNameInput) el.operationsDeskKidsChildNameInput.value = "";
          if (el.operationsDeskKidsParentNameInput) el.operationsDeskKidsParentNameInput.value = "";
          if (el.operationsDeskKidsParentPhoneInput) el.operationsDeskKidsParentPhoneInput.value = "";
          if (el.operationsDeskKidsParentEmailInput) el.operationsDeskKidsParentEmailInput.value = "";
        }
      });
    }

    if (el.operationsDeskKidsPickupSelect) {
      el.operationsDeskKidsPickupSelect.addEventListener("change", () => {
        state.operationsDesk.kidsSelectedCheckInId = String(el.operationsDeskKidsPickupSelect.value || "").trim();
      });
    }

    if (el.operationsDeskDoorMemberForm) {
      el.operationsDeskDoorMemberForm.addEventListener("submit", (event) => {
        submitOperationsDeskDoorMember(event).catch((err) => toast(err?.message || "Could not check in member.", "error"));
      });
    }

    if (el.operationsDeskDoorVisitorForm) {
      el.operationsDeskDoorVisitorForm.addEventListener("submit", (event) => {
        submitOperationsDeskDoorVisitor(event).catch((err) => toast(err?.message || "Could not check in visitor.", "error"));
      });
    }

    if (el.operationsDeskRegistrationForm) {
      el.operationsDeskRegistrationForm.addEventListener("submit", (event) => {
        submitOperationsDeskRegistration(event).catch((err) => toast(err?.message || "Could not register member.", "error"));
      });
    }

    if (el.operationsDeskEventForm) {
      el.operationsDeskEventForm.addEventListener("submit", (event) => {
        submitOperationsDeskEvent(event).catch((err) => toast(err?.message || "Could not check in ticket.", "error"));
      });
    }

    if (el.operationsDeskKidsCheckinForm) {
      el.operationsDeskKidsCheckinForm.addEventListener("submit", (event) => {
        submitOperationsDeskKidsCheckIn(event).catch((err) => toast(err?.message || "Could not check in child.", "error"));
      });
    }

    if (el.operationsDeskKidsPickupForm) {
      el.operationsDeskKidsPickupForm.addEventListener("submit", (event) => {
        submitOperationsDeskKidsPickup(event).catch((err) => toast(err?.message || "Could not record pickup.", "error"));
      });
    }

    if (el.registerDoorPersonBtn) {
      el.registerDoorPersonBtn.addEventListener("click", () => {
        void openOperationsCheckInDesk({ mode: "registration" }).catch((err) =>
          toast(err?.message || "Could not open registration desk.", "error")
        );
      });
    }

    if (el.addChildProfileBtn) {
      el.addChildProfileBtn.addEventListener("click", () => {
        try {
          openOperationsChildrenCreateEditor();
        } catch (err) {
          toast(err?.message || "Could not open child profile form.", "error");
        }
      });
    }

    if (el.operationsChildrenLaunchBtn) {
      el.operationsChildrenLaunchBtn.addEventListener("click", () => {
        scrollToOperationsSection("operationsChildrenRosterSection");
      });
    }

    if (el.operationsChildrenRosterBtn) {
      el.operationsChildrenRosterBtn.addEventListener("click", () => {
        scrollToOperationsSection("operationsChildrenRosterSection");
      });
    }

    if (el.operationsChildrenPickupBtn) {
      el.operationsChildrenPickupBtn.addEventListener("click", () => {
        if (el.operationsChildrenPickupBtn.disabled) return;
        void openOperationsCheckInDesk({
          mode: "kids",
          kidsAction: "pickup",
          serviceId: state.operationsChildrenService?.id || state.operationsDesk.serviceId || "",
        }).catch((err) => toast(err?.message || "Could not open kids pickup desk.", "error"));
      });
    }

    if (el.operationsChildrenSearchInput) {
      el.operationsChildrenSearchInput.addEventListener("input", () => {
        readOperationsChildrenFilters();
        rerenderOperationsChildrenFromState();
      });
    }

    if (el.operationsChildrenSourceFilter) {
      el.operationsChildrenSourceFilter.addEventListener("change", () => {
        readOperationsChildrenFilters();
        rerenderOperationsChildrenFromState();
      });
    }

    if (el.operationsChildrenFiltersResetBtn) {
      el.operationsChildrenFiltersResetBtn.addEventListener("click", () => {
        state.operationsChildrenFilters = { search: "", source: "ALL" };
        writeOperationsChildrenFilters();
        rerenderOperationsChildrenFromState();
      });
    }

    if (el.operationsChildrenEditorCancelBtn) {
      el.operationsChildrenEditorCancelBtn.addEventListener("click", () => {
        closeOperationsChildrenEditor();
      });
    }

    if (el.operationsChildrenDialog) {
      el.operationsChildrenDialog.addEventListener("close", () => {
        if (normalizeOperationsChildrenEditorMode(state.operationsChildrenEditor?.mode) === "idle") return;
        state.operationsChildrenEditor = createInitialOperationsChildrenEditorState();
        setOperationsChildrenEditorValues(createOperationsChildrenEditorDefaults());
        renderOperationsChildrenEditor();
      });
    }

    if (el.operationsChildrenEditorResetBtn) {
      el.operationsChildrenEditorResetBtn.addEventListener("click", () => {
        resetOperationsChildrenEditorToDefaults();
      });
    }

    if (el.operationsChildrenParentLookupBtn) {
      el.operationsChildrenParentLookupBtn.addEventListener("click", () => {
        lookupOperationsChildrenEditorParent().catch((err) =>
          toast(err?.message || "Could not find the household.", "error")
        );
      });
    }

    if (el.operationsChildrenParentRefInput) {
      el.operationsChildrenParentRefInput.addEventListener("keydown", (event) => {
        if (event.key !== "Enter") return;
        event.preventDefault();
        lookupOperationsChildrenEditorParent().catch((err) =>
          toast(err?.message || "Could not find the household.", "error")
        );
      });
    }

    if (el.operationsChildrenEditorForm) {
      el.operationsChildrenEditorForm.addEventListener("submit", (event) => {
        submitOperationsChildrenEditor(event).catch((err) => toast(err?.message || "Could not save child profile.", "error"));
      });
    }

    if (el.walkInChildCheckinBtn) {
      el.walkInChildCheckinBtn.addEventListener("click", () => {
        void openOperationsCheckInDesk({
          mode: "kids",
          kidsAction: "checkin",
          serviceId: state.operationsChildrenService?.id || state.operationsDesk.serviceId || "",
          source: "WALK_IN",
        }).catch((err) => toast(err?.message || "Could not open kids desk.", "error"));
      });
    }

    if (el.operationsGroupsBody) {
      el.operationsGroupsBody.addEventListener("click", (event) => {
        const origin = event.target;
        if (!(origin instanceof Element)) return;
        const rowEl = origin.closest("tr[data-group-id]");
        if (!rowEl) return;
        const groupId = rowEl.getAttribute("data-group-id");
        if (!groupId) return;
        state.operationsGroupId = groupId;
        if (el.operationsGroupsAdvancedDetails) {
          el.operationsGroupsAdvancedDetails.open = true;
        }
        void loadOperationsWorkspace({ view: "groups" });
      });
      el.operationsGroupsBody.addEventListener("keydown", (event) => {
        const origin = event.target;
        if (!(origin instanceof Element)) return;
        if (event.key !== "Enter" && event.key !== " ") return;
        const rowEl = origin.closest("tr[data-group-id]");
        if (!rowEl) return;
        const groupId = rowEl.getAttribute("data-group-id");
        if (!groupId) return;
        event.preventDefault();
        state.operationsGroupId = groupId;
        if (el.operationsGroupsAdvancedDetails) {
          el.operationsGroupsAdvancedDetails.open = true;
        }
        void loadOperationsWorkspace({ view: "groups" });
      });
    }

    if (el.operationsServicesBody) {
      el.operationsServicesBody.addEventListener("click", (event) => {
        const origin = event.target;
        if (!(origin instanceof Element)) return;
        const actionEl = origin.closest("button[data-service-action][data-id]");
        if (!actionEl) return;
        const serviceId = actionEl.getAttribute("data-id");
        const action = actionEl.getAttribute("data-service-action");
        if (!serviceId || !action) return;
        if (action === "member") {
          void openOperationsCheckInDesk({ mode: "door", doorMode: "member", serviceId }).catch((err) =>
            toast(err?.message || "Could not open door desk.", "error")
          );
          return;
        }
        if (action === "visitor") {
          void openOperationsCheckInDesk({ mode: "door", doorMode: "visitor", serviceId }).catch((err) =>
            toast(err?.message || "Could not open visitor desk.", "error")
          );
          return;
        }
        if (action === "edit") {
          const row = findOperationsServiceRow(serviceId);
          if (!row) {
            toast("Could not load this service.", "error");
            return;
          }
          openOperationsServiceEditDialog(row);
          return;
        }
        if (action === "stream") {
          void openServiceStreamLink(serviceId).catch((err) => toast(err?.message || "Could not open stream link.", "error"));
        }
      });
    }

    if (el.operationsEventsBody) {
      el.operationsEventsBody.addEventListener("click", (event) => {
        const origin = event.target;
        if (!(origin instanceof Element)) return;
        const actionEl = origin.closest("button[data-event-action][data-id]");
        if (!actionEl) return;
        const eventId = String(actionEl.getAttribute("data-id") || "").trim();
        const action = String(actionEl.getAttribute("data-event-action") || "").trim();
        if (!eventId || !action) return;
        const row = state.operationsEventRows.find((item) => String(item?.id || "").trim() === eventId) || null;
        if (action === "edit" && row) {
          openOperationsEventEditDialog(row);
          return;
        }
        if (action === "share" && row) {
          void shareOperationsEventPublicLink(row).catch((err) =>
            toast(err?.message || "Could not share the public event link.", "error")
          );
          return;
        }
        if (action === "desk") {
          void openOperationsCheckInDesk({ mode: "event", eventId }).catch((err) =>
            toast(err?.message || "Could not open event desk.", "error")
          );
        }
      });
    }

    if (el.operationsChildrenBody) {
      el.operationsChildrenBody.addEventListener("click", (event) => {
        const origin = event.target;
        if (!(origin instanceof Element)) return;
        const actionEl = origin.closest("button[data-child-profile-action][data-id]");
        if (!actionEl) return;
        const rowKey = actionEl.getAttribute("data-id");
        const action = actionEl.getAttribute("data-child-profile-action");
        if (!rowKey || !action) return;
        if (action === "checkin") {
          const row = findOperationsChildRow(rowKey);
          void openOperationsCheckInDesk({
            mode: "kids",
            kidsAction: "checkin",
            serviceId: state.operationsChildrenService?.id || state.operationsDesk.serviceId || "",
            childRow: row,
          }).catch((err) => toast(err?.message || "Could not open kids desk.", "error"));
          return;
        }
        if (action === "edit") {
          try {
            openOperationsChildrenEditEditor(rowKey);
          } catch (err) {
            toast(err?.message || "Could not open child profile form.", "error");
          }
        }
      });
    }

    if (el.operationsChildrenCheckinsBody) {
      el.operationsChildrenCheckinsBody.addEventListener("click", (event) => {
        const origin = event.target;
        if (!(origin instanceof Element)) return;
        const actionEl = origin.closest("button[data-child-checkin-action][data-id]");
        if (!actionEl) return;
        const checkInId = actionEl.getAttribute("data-id");
        const action = actionEl.getAttribute("data-child-checkin-action");
        if (!checkInId || action !== "pickup") return;
        const checkInRow = findOperationsChildrenCheckInRow(checkInId);
        void openOperationsCheckInDesk({
          mode: "kids",
          kidsAction: "pickup",
          serviceId: checkInRow?.serviceId || state.operationsChildrenService?.id || state.operationsDesk.serviceId || "",
          checkInId,
        }).catch((err) => toast(err?.message || "Could not open kids pickup desk.", "error"));
      });
    }

    el.churchForm.addEventListener("submit", onSaveChurch);
    if (el.churchLogoFileInput) {
      el.churchLogoFileInput.addEventListener("change", async () => {
        const file = el.churchLogoFileInput.files && el.churchLogoFileInput.files[0];
        if (!file) return;
        try {
          const dataUrl = await readFileAsDataUrl(file, { label: "Church logo", maxBytes: 2 * 1024 * 1024 });
          if (el.churchLogoUrlInput) el.churchLogoUrlInput.value = dataUrl;
          renderChurchLogoSetupPreview(dataUrl);
        } catch (err) {
          if (el.churchLogoFileInput) el.churchLogoFileInput.value = "";
          toast(err.message || "Could not upload church logo.", "error");
        }
      });
    }
    if (el.churchLogoUrlInput) {
      el.churchLogoUrlInput.addEventListener("input", () => {
        renderChurchLogoSetupPreview(el.churchLogoUrlInput.value || "");
      });
    }
    el.adminProfileForm.addEventListener("submit", onSaveAdminProfile);

    if (el.deviceAccountForm) {
      el.deviceAccountForm.addEventListener("submit", async (event) => {
        try {
          await onSaveDeviceAccount(event);
        } catch (err) {
          toast(err?.message || "Could not save desk device.", "error");
        }
      });
    }

    if (el.refreshDeviceAccountsBtn) {
      el.refreshDeviceAccountsBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshDeviceAccountsBtn, true, "Refreshing...", "Refresh devices");
          await loadSettingsDeviceAccounts();
        } catch (err) {
          toast(err?.message || "Could not refresh desk devices.", "error");
        } finally {
          setBusy(el.refreshDeviceAccountsBtn, false, "Refreshing...", "Refresh devices");
        }
      });
    }

    if (el.deviceAccountsList) {
      el.deviceAccountsList.addEventListener("click", async (event) => {
        const origin = event.target;
        if (!(origin instanceof Element)) return;
        const button = origin.closest("[data-device-account-action][data-id]");
        if (!(button instanceof HTMLButtonElement)) return;
        const accountId = String(button.getAttribute("data-id") || "").trim();
        const action = String(button.getAttribute("data-device-account-action") || "").trim().toLowerCase();
        if (!accountId || !action) return;
        try {
          if (action === "reset") {
            await resetSettingsDeviceAccountPassword(accountId);
            return;
          }
          if (action === "remove") {
            await removeSettingsDeviceAccount(accountId);
          }
        } catch (err) {
          toast(err?.message || "Could not update desk device.", "error");
        }
      });
    }

    if (el.refreshAdminAlertsBtn) {
      el.refreshAdminAlertsBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshAdminAlertsBtn, true, "Refreshing...", "Refresh alerts");
          await loadAdminAlerts();
        } catch (err) {
          toast(err.message || "Could not refresh alerts.", "error");
        } finally {
          setBusy(el.refreshAdminAlertsBtn, false, "Refreshing...", "Refresh alerts");
        }
      });
    }

    if (el.markAllAdminAlertsReadBtn) {
      el.markAllAdminAlertsReadBtn.addEventListener("click", async () => {
        try {
          await markAllAdminNotificationsRead();
        } catch (err) {
          toast(err.message || "Could not mark all alerts read.", "error");
        }
      });
    }

    if (el.adminAlertsList) {
      el.adminAlertsList.addEventListener("click", (event) => {
        const origin = event.target;
        if (!(origin instanceof Element)) return;
        const button = origin.closest("[data-admin-alert-action='read']");
        if (!(button instanceof HTMLButtonElement)) return;
        const id = String(button.getAttribute("data-id") || "").trim();
        if (!id) return;
        markAdminNotificationRead(id, button).catch((err) => toast(err.message || "Could not mark alert read.", "error"));
      });
    }

    if (el.refreshAdminWhatsAppConsentBtn) {
      el.refreshAdminWhatsAppConsentBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshAdminWhatsAppConsentBtn, true, "Refreshing...", "Refresh");
          await Promise.all([loadAdminWhatsAppConsent(), loadAdminPushTokens()]);
        } catch (err) {
          toast(err.message || "Could not refresh WhatsApp consent.", "error");
        } finally {
          setBusy(el.refreshAdminWhatsAppConsentBtn, false, "Refreshing...", "Refresh");
        }
      });
    }

    if (el.adminWhatsAppConsentForm) {
      el.adminWhatsAppConsentForm.addEventListener("submit", async (event) => {
        try {
          await onSaveAdminWhatsAppConsent(event);
        } catch (err) {
          toast(err.message || "Could not save WhatsApp consent.", "error");
        }
      });
    }

    if (el.saveAccountantAccessBtn) {
      el.saveAccountantAccessBtn.addEventListener("click", async () => {
        if (!isChurchAdminRole(state.profile?.role)) {
          toast("Only admins can change accountant access.", "error");
          return;
        }

        const selectedTabs = normalizeAllowedTabs(readAccountantTabsFromUi()).filter((tab) => tab !== "settings");
        if (!selectedTabs.length) {
          toast("Select at least one tab for accountant access.", "error");
          return;
        }

        try {
          setBusy(el.saveAccountantAccessBtn, true, "Saving...", "Save access");
          const data = await apiRequest("/api/admin/portal-settings", {
            method: "PATCH",
            body: { accountantTabs: selectedTabs },
          });
          state.portalSettings.accountantTabs = (data && data.settings && data.settings.accountantTabs) || selectedTabs;
          setAccountantTabsInUi(state.portalSettings.accountantTabs);
          toast("Accountant access saved.", "success");
        } catch (err) {
          toast(err.message || "Could not save accountant access.", "error");
        } finally {
          setBusy(el.saveAccountantAccessBtn, false, "Saving...", "Save access");
        }
      });
    }

    if (el.openPayfastConnectBtn) {
      el.openPayfastConnectBtn.addEventListener("click", () => {
        if (!isChurchAdminRole(state.profile?.role)) {
          toast("Only church admins can connect PayFast.", "error");
          return;
        }
        openPayfastConnectDialog();
      });
    }

    if (el.refreshPayfastStatusBtn) {
      el.refreshPayfastStatusBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshPayfastStatusBtn, true, "Refreshing...", "Refresh status");
          await loadPayfastStatus();
          toast("PayFast status refreshed.", "info", 1600);
        } catch (err) {
          toast(err.message || "Could not refresh PayFast status.", "error");
        } finally {
          setBusy(el.refreshPayfastStatusBtn, false, "Refreshing...", "Refresh status");
        }
      });
    }

    if (el.growthPlanSelect) {
      el.growthPlanSelect.addEventListener("change", () => {
        syncGrowthPlanHint();
      });
    }

    if (el.requestGrowthActivationBtn) {
      el.requestGrowthActivationBtn.addEventListener("click", () => {
        requestGrowthActivation().catch((err) => {
          toast(err?.message || "Could not activate ChurPay Growth.", "error");
        });
      });
    }

    if (el.cancelGrowthSubscriptionBtn) {
      el.cancelGrowthSubscriptionBtn.addEventListener("click", () => {
        cancelGrowthSubscription().catch((err) => {
          toast(err?.message || "Could not cancel ChurPay Growth.", "error");
        });
      });
    }

    if (el.refreshGrowthSubscriptionBtn) {
      el.refreshGrowthSubscriptionBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshGrowthSubscriptionBtn, true, "Refreshing...", "Refresh status");
          await loadGrowthSubscription();
          toast("Growth status refreshed.", "info", 1600);
        } catch (err) {
          toast(err?.message || "Could not refresh Growth status.", "error");
        } finally {
          setBusy(el.refreshGrowthSubscriptionBtn, false, "Refreshing...", "Refresh status");
        }
      });
    }

    if (el.payfastModalCloseBtn) {
      el.payfastModalCloseBtn.addEventListener("click", () => closePayfastConnectDialog());
    }
    if (el.payfastConnectSubmitBtn) {
      el.payfastConnectSubmitBtn.addEventListener("click", () => {
        onPayfastConnectSubmit().catch((err) => toast(err.message || "Could not connect PayFast.", "error"));
      });
    }
    if (el.payfastDisconnectBtn) {
      el.payfastDisconnectBtn.addEventListener("click", () => {
        onPayfastDisconnect().catch((err) => toast(err.message || "Could not disconnect PayFast.", "error"));
      });
    }

    window.addEventListener("popstate", () => {
      const parsed = pathToTab(window.location.pathname);
      switchTab(parsed, false, { resetOperationsView: parsed === "operations" });
    });
  }

  async function init() {
    installBrandLogoFallback();
    bindEvents();
    syncChurchLifeViewUi();
    setSidebarOpen(false);

    applyTheme("light");

    showLoading(true);
    window.setTimeout(() => {
      if (el.loadingScreen && !el.loadingScreen.classList.contains("hidden")) {
        showLoading(false);
      }
    }, 8000);

    const storedToken = window.localStorage.getItem(TOKEN_KEY);
    if (!storedToken) {
      stopInactivityWatch();
      showAuth(true);
      syncGrowthPlanHint();
      switchTab(pathToTab(window.location.pathname), false);
      showLoading(false);
      return;
    }

    try {
      setToken(storedToken);
      showAuth(false);
      startInactivityWatch();
      await bootstrapPortal();
      toast("Session restored.", "info", 1800);
    } catch (err) {
      stopInactivityWatch();
      setToken("");
      showAuth(true);
      showAuthError("Session expired. Please sign in again.");
      toast(err.message || "Session expired. Please sign in again.", "error");
    } finally {
      showLoading(false);
    }
  }

  init();
})();
