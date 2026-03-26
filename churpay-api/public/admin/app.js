(function () {
  "use strict";

  const TOKEN_KEY = "churpay.admin.token";
  const THEME_KEY = "churpay.admin.theme";
  const LAST_ACTIVITY_KEY = "churpay.admin.lastActivityAt";
  const INACTIVITY_TIMEOUT_MS = 15 * 60 * 1000;
  const INACTIVITY_WARNING_BEFORE_MS = 60 * 1000;
  const ACTIVITY_EVENTS = ["pointerdown", "click", "keydown", "touchstart", "input", "wheel"];
  const SYSTEM_THEME_QUERY = "(prefers-color-scheme: dark)";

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
    dashboardTransactions: [],
    homeVisitorFollowupPreview: null,
    homePrayerRequests: null,
    homeOperationsOverview: null,
    homeServicesData: null,
    homeChildrenCheckins: null,
    homeAttendanceData: null,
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
    growthSubscription: null,
    operationsView: "overview",
    communicationsEntry: "followups",
    operationsGroupId: "",
    operationsGroupRows: [],
    operationsFollowupRows: [],
    operationsFollowupSelectedId: "",
    operationsFollowupRecordCache: {},
    operationsAttendanceRows: [],
    operationsAttendanceSummary: null,
    operationsServiceRows: [],
    operationsEventRows: [],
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

  const CHURCH_LIFE_VIEWS = [
    "overview",
    "attendance",
    "insights",
    "services",
    "followups",
    "groups",
    "prayer",
    "events",
    "broadcasts",
    "volunteers",
    "children",
  ];
  const CHURCH_LIFE_VIEW_ALIASES = {
    schedules: "volunteers",
    crm: "followups",
    events: "events",
    attendance: "attendance",
  };
  const CHURCH_LIFE_VIEW_TITLE = {
    overview: "Overview",
    attendance: "Attendance",
    insights: "Insights",
    services: "Services & Check-ins",
    followups: "Care",
    groups: "Groups",
    prayer: "Prayer",
    events: "Events",
    broadcasts: "Broadcasts",
    volunteers: "Volunteers & Rotas",
    children: "Children's Church",
  };
  const CHURCH_LIFE_VIEW_PANELS = {
    overview: ["operationsViewOverview"],
    attendance: ["operationsViewAttendance"],
    insights: ["operationsViewInsights"],
    services: ["operationsViewServices"],
    followups: ["operationsViewFollowups"],
    groups: ["operationsViewGroups"],
    prayer: ["operationsViewPrayer"],
    events: ["operationsViewEvents"],
    broadcasts: ["operationsViewBroadcasts"],
    volunteers: ["operationsViewVolunteers", "operationsViewSchedules"],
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
    loginForm: $("loginForm"),
    credentialFields: $("credentialFields"),
    identifierInput: $("identifierInput"),
    passwordInput: $("passwordInput"),
    twoFactorFields: $("twoFactorFields"),
    twoFactorHint: $("twoFactorHint"),
    twoFactorCodeInput: $("twoFactorCodeInput"),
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
    promptLabel: $("promptLabel"),
    promptInput: $("promptInput"),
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
    dashboardTotalsBody: $("dashboardTotalsBody"),
    financeWeeksSelect: $("financeWeeksSelect"),
    refreshFinanceBtn: $("refreshFinanceBtn"),
    financeMeta: $("financeMeta"),
    financeThisMonthAmount: $("financeThisMonthAmount"),
    financePreviousMonthAmount: $("financePreviousMonthAmount"),
    financeAmountChange: $("financeAmountChange"),
    financeThisMonthDonors: $("financeThisMonthDonors"),
    financeDonorChange: $("financeDonorChange"),
    financeThisMonthTransactions: $("financeThisMonthTransactions"),
    financeTransactionChange: $("financeTransactionChange"),
    financeRecurringGross: $("financeRecurringGross"),
    financeWeeklyTrendBody: $("financeWeeklyTrendBody"),
    financeRecentBody: $("financeRecentBody"),
    financeDonorSearchInput: $("financeDonorSearchInput"),
    financeDonorSourceSelect: $("financeDonorSourceSelect"),
    applyFinanceDonorFiltersBtn: $("applyFinanceDonorFiltersBtn"),
    financeDonorsMeta: $("financeDonorsMeta"),
    financeDonorsBody: $("financeDonorsBody"),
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
    txMeta: $("txMeta"),
    transactionsBody: $("transactionsBody"),
    txPrevBtn: $("txPrevBtn"),
    txNextBtn: $("txNextBtn"),
    txPageLabel: $("txPageLabel"),

    statementFromInput: $("statementFromInput"),
    statementToInput: $("statementToInput"),
    statementAllStatusesInput: $("statementAllStatusesInput"),
    loadStatementBtn: $("loadStatementBtn"),
    openStatementPrintBtn: $("openStatementPrintBtn"),
    downloadStatementBtn: $("downloadStatementBtn"),
    statementDonationTotal: $("statementDonationTotal"),
    statementFeeTotal: $("statementFeeTotal"),
    statementPayfastFeeTotal: $("statementPayfastFeeTotal"),
    statementNetReceivedTotal: $("statementNetReceivedTotal"),
    statementTotalCharged: $("statementTotalCharged"),
    statementTxCount: $("statementTxCount"),
    statementMeta: $("statementMeta"),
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
    operationsFollowupOpenPeopleBtn: $("operationsFollowupOpenPeopleBtn"),
    operationsFollowupMembersCard: $("operationsFollowupMembersCard"),
    operationsFollowupMembersMeta: $("operationsFollowupMembersMeta"),
    operationsFollowupMembersBody: $("operationsFollowupMembersBody"),
    operationsAttendanceMeta: $("operationsAttendanceMeta"),
    refreshOperationsAttendanceBtn: $("refreshOperationsAttendanceBtn"),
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
    operationsServicesMeta: $("operationsServicesMeta"),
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
    operationsBroadcastAudiencesBody: $("operationsBroadcastAudiencesBody"),
    operationsMessagingAudiencesTitle: $("operationsMessagingAudiencesTitle"),
    operationsMessagingTemplatesTitle: $("operationsMessagingTemplatesTitle"),
    operationsBroadcastTemplatesBody: $("operationsBroadcastTemplatesBody"),
    operationsVolunteersMeta: $("operationsVolunteersMeta"),
    operationsVolunteersFocusKicker: $("operationsVolunteersFocusKicker"),
    operationsVolunteersFocusTitle: $("operationsVolunteersFocusTitle"),
    operationsVolunteersFocusMeta: $("operationsVolunteersFocusMeta"),
    operationsVolunteersFocusBadge: $("operationsVolunteersFocusBadge"),
    operationsVolunteersFocusContext: $("operationsVolunteersFocusContext"),
    operationsVolunteersSchedulesBtn: $("operationsVolunteersSchedulesBtn"),
    operationsSchedulesMeta: $("operationsSchedulesMeta"),
    createGroupBtn: $("createGroupBtn"),
    operationsGroupsMeta: $("operationsGroupsMeta"),
    operationsGroupsTotal: $("operationsGroupsTotal"),
    operationsGroupsActive: $("operationsGroupsActive"),
    operationsGroupsMembers: $("operationsGroupsMembers"),
    operationsGroupsMeetings: $("operationsGroupsMeetings"),
    operationsGroupsBody: $("operationsGroupsBody"),
    operationsGroupDetailMeta: $("operationsGroupDetailMeta"),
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
    operationsInsightsAttendees: $("operationsInsightsAttendees"),
    operationsInsightsFocusKicker: $("operationsInsightsFocusKicker"),
    operationsInsightsFocusTitle: $("operationsInsightsFocusTitle"),
    operationsInsightsFocusMeta: $("operationsInsightsFocusMeta"),
    operationsInsightsFocusBadge: $("operationsInsightsFocusBadge"),
    operationsInsightsFocusContext: $("operationsInsightsFocusContext"),
    operationsInsightsCareBtn: $("operationsInsightsCareBtn"),
    operationsInsightsCommsBtn: $("operationsInsightsCommsBtn"),
    operationsInsightsFirstTime: $("operationsInsightsFirstTime"),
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
    saveChurchBtn: $("saveChurchBtn"),
    adminProfileForm: $("adminProfileForm"),
    adminFullNameInput: $("adminFullNameInput"),
    adminPhoneInput: $("adminPhoneInput"),
    adminEmailInput: $("adminEmailInput"),
    adminPasswordInput: $("adminPasswordInput"),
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

  function renderTransactionFundDisplay(tx) {
    const fundName = tx?.fundName || tx?.fundCode || "-";
    const source = String(tx?.paymentSource || "").toUpperCase();
    const note = source === "EVENT_TICKET" ? "Event ticket" : (tx?.fundCode && tx?.fundCode !== fundName ? String(tx.fundCode) : "");
    if (!note) return escapeHtml(fundName);
    return `
      <div class="transaction-fund-cell">
        <div class="transaction-fund-main">${escapeHtml(fundName)}</div>
        <div class="transaction-fund-meta">${escapeHtml(note)}</div>
      </div>
    `;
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
    if (provider === "cash") return "CASH";
    return provider.toUpperCase();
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

  function renderTransactionActions(row) {
    const paymentIntentId = row?.paymentIntentId || row?.payment_intent_id || "";
    if (!paymentIntentId) return `<span class="muted">-</span>`;
    if (!needsCashApproval(row)) return `<span class="muted">-</span>`;

    return `
      <div class="actions-cell">
        <button class="btn primary" data-action="cash-confirm" data-id="${escapeHtml(paymentIntentId)}" type="button">Confirm cash</button>
        <button class="btn danger" data-action="cash-reject" data-id="${escapeHtml(paymentIntentId)}" type="button">Reject</button>
      </div>
    `.trim();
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
      applyTheme(event.newValue || "system");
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

  function normalizeThemePreference(theme) {
    if (theme === "light" || theme === "dark" || theme === "system") return theme;
    return "system";
  }

  function systemTheme() {
    if (!systemThemeMedia) return "dark";
    return systemThemeMedia.matches ? "dark" : "light";
  }

  function resolveTheme(themePreference) {
    const preference = normalizeThemePreference(themePreference);
    if (preference === "system") return systemTheme();
    return preference;
  }

  function currentThemePreference() {
    return normalizeThemePreference(window.localStorage.getItem(THEME_KEY) || "system");
  }

  function renderThemeToggleLabel(preference, resolvedTheme) {
    if (!el.themeToggleBtn) return;
    if (preference === "system") {
      el.themeToggleBtn.textContent = `Device mode: ${resolvedTheme === "dark" ? "Dark" : "Light"}`;
      return;
    }
    el.themeToggleBtn.textContent = `Locked: ${resolvedTheme === "dark" ? "Dark" : "Light"} (use device mode)`;
  }

  function applyTheme(themePreference) {
    const preference = normalizeThemePreference(themePreference);
    const resolvedTheme = resolveTheme(preference);
    document.documentElement.setAttribute("data-theme", resolvedTheme);
    window.localStorage.setItem(THEME_KEY, preference);
    renderThemeToggleLabel(preference, resolvedTheme);
  }

  function startSystemThemeSync() {
    if (!systemThemeMedia || systemThemeListening) return;
    const onSystemThemeChange = () => {
      if (currentThemePreference() !== "system") return;
      applyTheme("system");
    };
    if (typeof systemThemeMedia.addEventListener === "function") {
      systemThemeMedia.addEventListener("change", onSystemThemeChange);
    } else if (typeof systemThemeMedia.addListener === "function") {
      systemThemeMedia.addListener(onSystemThemeChange);
    }
    systemThemeListening = true;
  }

  function currentTheme() {
    return document.documentElement.getAttribute("data-theme") || "dark";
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
      const sources = [
        img.getAttribute("src"),
        "/assets/brand/churpay-logo.svg",
        "/assets/brand/churpay-logo-500x250.png",
        "/assets/brand/churpay-logo.png",
        "/assets/brand/churpay-mark.svg",
        "/favicon.png",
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
    placeholder = "",
    value = "",
    okLabel = "Submit",
    cancelLabel = "Cancel",
    okVariant = "primary", // "primary" | "danger"
    inputType = "text",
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
      el.promptTitle.textContent = title || "Enter details";
      el.promptBody.textContent = body || "Please enter a value.";
      el.promptLabel.textContent = label || "Value";
      el.promptInput.type = inputType || "text";
      el.promptInput.placeholder = placeholder || "";
      el.promptInput.value = value == null ? "" : String(value);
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
        const typed = accepted ? String(el.promptInput.value || "") : null;
        el.promptInput.removeEventListener("keydown", onEnter);
        el.promptDialog.removeEventListener("close", onClose);
        resolve(typed);
      };

      el.promptInput.addEventListener("keydown", onEnter);
      el.promptDialog.addEventListener("close", onClose);
      el.promptDialog.showModal();
      window.setTimeout(() => el.promptInput.focus(), 20);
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
    let html = "";
    for (let i = 0; i < rowsSafe; i += 1) {
      html += `<tr class="skeleton-row">${"<td>&nbsp;</td>".repeat(colsSafe)}</tr>`;
    }
    tbody.innerHTML = html;
  }

  function renderEmpty(tbody, cols, message, ctaLabel, ctaId) {
    if (!tbody) return;
    const button = ctaLabel && ctaId ? `<button id="${ctaId}" class="btn ghost" type="button">${escapeHtml(ctaLabel)}</button>` : "";
    tbody.innerHTML = `
      <tr>
        <td colspan="${Number(cols || 1)}">
          <div class="empty-state">${escapeHtml(message || "No records found.")} ${button}</div>
        </td>
      </tr>
    `;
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
    if (el.operationsTitle) el.operationsTitle.textContent = commsActive ? "Comms" : "Church Life";
    if (el.operationsShellChip) el.operationsShellChip.textContent = commsActive ? "Comms" : "Church Life";
    if (el.refreshOperationsBtn) {
      el.refreshOperationsBtn.textContent = commsActive ? "Refresh Comms" : "Refresh Church Life";
    }
    if (el.communicationsGuideCard) {
      el.communicationsGuideCard.classList.toggle("hidden", !commsActive);
    }

    $$("[data-communications-entry]").forEach((button) => {
      const entry = String(button.getAttribute("data-communications-entry") || "").trim().toLowerCase();
      const active = commsActive && entry === String(state.communicationsEntry || "").trim().toLowerCase();
      button.classList.toggle("is-active", active);
      button.setAttribute("aria-pressed", active ? "true" : "false");
    });

    if (el.operationsFollowupsTitle) {
      el.operationsFollowupsTitle.textContent = commsActive ? "Member follow-ups" : "Care";
    }
    if (el.createFollowupBtn) el.createFollowupBtn.textContent = commsActive ? "Create follow-up" : "Create care task";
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

    const config = workspaceDockConfigForTab(tabName);
    if (!config || !Array.isArray(config.tabs) || !config.tabs.length) {
      el.workspaceDock.classList.add("hidden");
      el.workspaceDockActions.innerHTML = "";
      return;
    }

    el.workspaceDock.classList.remove("hidden");
    el.workspaceDockLabel.textContent = config.label || "Workspace flow";
    el.workspaceDockTitle.textContent = config.title || "";
    el.workspaceDockActions.innerHTML = config.tabs
      .map((tab) => {
        const isActive = tab === tabName;
        return `
          <button
            class="btn ghost workspace-tab${isActive ? " is-active" : ""}"
            type="button"
            data-jump-tab="${escapeHtml(tab)}"
            aria-pressed="${isActive ? "true" : "false"}"
          >
            ${escapeHtml(TAB_TITLE[tab] || tab)}
          </button>
        `;
      })
      .join("");
  }

  function ensureStatementDateDefaults() {
    if (el.statementFromInput && !el.statementFromInput.value) el.statementFromInput.value = isoStartOfMonthLocal();
    if (el.statementToInput && !el.statementToInput.value) el.statementToInput.value = isoTodayLocal();
  }

  function handlePortalLoadError(err, fallbackMessage) {
    if (!err) return;
    if (err.status === 401) {
      void onLogout({ silent: true, reason: "Session expired. Please sign in again." });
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
      el.adminAlertsList.innerHTML = `<div class="empty-state">Alerts are unavailable on this deploy right now.</div>`;
      return;
    }
    if (!items.length) {
      el.adminAlertsList.innerHTML = `<div class="empty-state">When something happens, your account alerts will appear here.</div>`;
      return;
    }

    el.adminAlertsList.innerHTML = items
      .map((row) => {
        const id = String(row?.id || "").trim();
        const title = String(row?.title || "Alert").trim() || "Alert";
        const body = String(row?.body || "").trim();
        const type = labelizeToken(row?.type || "ALERT");
        const isUnread = !row?.readAt;
        return `
          <article class="settings-alert-item${isUnread ? " is-unread" : ""}">
            <div class="settings-alert-item-head">
              <div>
                <h3>${escapeHtml(title)}</h3>
                <div class="table-note">${escapeHtml(type)}${row?.createdAt ? ` | ${escapeHtml(formatDate(row.createdAt))}` : ""}</div>
              </div>
              <span class="badge ${isUnread ? "pending" : "inactive"}">${isUnread ? "Unread" : "Read"}</span>
            </div>
            <p>${escapeHtml(body || "No additional message for this alert.")}</p>
            <div class="settings-alert-item-actions">
              ${
                isUnread
                  ? `<button class="btn ghost" type="button" data-admin-alert-action="read" data-id="${escapeHtml(id)}">Mark read</button>`
                  : `<span class="table-note">Read ${escapeHtml(formatDate(row?.readAt || row?.createdAt || ""))}</span>`
              }
            </div>
          </article>
        `;
      })
      .join("");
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
      el.adminPushTokensList.innerHTML = `<div class="empty-state">Push device status is unavailable on this deploy.</div>`;
      return;
    }
    if (!tokens.length) {
      el.adminPushTokensList.innerHTML = `<div class="empty-state">No linked mobile devices found.</div>`;
      return;
    }

    el.adminPushTokensList.innerHTML = tokens
      .map(
        (row) => `
          <div class="settings-device-item">
            <strong>${escapeHtml(labelizeToken(row?.platform || "device"))}</strong>
            <span>${escapeHtml(String(row?.tokenMasked || row?.deviceId || "Linked device").trim() || "Linked device")}</span>
            <span class="table-note">${escapeHtml(formatDate(row?.lastSeenAt || row?.createdAt || ""))}</span>
          </div>
        `
      )
      .join("");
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
      el.deviceAccountsList.innerHTML = `<div class="empty-state">Desk device controls are unavailable on this deploy right now.</div>`;
      return;
    }
    if (!rows.length) {
      el.deviceAccountsList.innerHTML = `<div class="empty-state">No desk devices configured yet.</div>`;
      return;
    }

    el.deviceAccountsList.innerHTML = rows
      .map((row) => {
        const accountId = String(row?.id || "").trim();
        const memberId = String(row?.memberId || "").trim();
        const identity = [String(row?.phone || "").trim(), String(row?.email || "").trim()].filter(Boolean).join(" | ") || "No phone or email";
        const updatedAt = row?.updatedAt || row?.createdAt || "";
        return `
          <article class="settings-device-item">
            <div class="settings-device-item-head">
              <div>
                <strong>${escapeHtml(labelizeDeviceMode(row?.deviceMode))}</strong>
                <div class="table-note">${escapeHtml(String(row?.fullName || "").trim() || "Unnamed desk device")}</div>
              </div>
              <span class="badge inactive">${escapeHtml(labelizeDeviceMode(row?.deviceMode))}</span>
            </div>
            <div class="table-note">${escapeHtml(identity)}${memberId ? ` | ${escapeHtml(memberId)}` : ""}${updatedAt ? ` | Updated ${escapeHtml(formatDate(updatedAt))}` : ""}</div>
            <div class="settings-device-item-actions">
              <button class="btn ghost" type="button" data-device-account-action="reset" data-id="${escapeHtml(accountId)}">Reset password</button>
              <button class="btn ghost" type="button" data-device-account-action="remove" data-id="${escapeHtml(accountId)}">Remove device</button>
            </div>
          </article>
        `;
      })
      .join("");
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
      el.adminAlertsList.innerHTML = `<div class="empty-state">Loading alerts...</div>`;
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
      el.deviceAccountsList.innerHTML = `<div class="empty-state">Loading desk devices...</div>`;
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
      tasks.push(loadPayfastStatus());
    } else {
      showPayfastSetupCard(false);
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

  async function loadProfile() {
    const data = await apiRequest("/api/auth/me");
    const profile = data && (data.profile || data.member);
    ensureAdminProfile(profile);
    state.profile = profile;

    el.adminIdentity.textContent = `${profile.fullName || profile.email || profile.phone || "Admin"} (${profile.role})`;
    el.adminFullNameInput.value = profile.fullName || "";
    el.adminPhoneInput.value = profile.phone || "";
    el.adminEmailInput.value = profile.email || "";

    if (profile.churchName) {
      el.churchName.textContent = profile.churchName;
    } else {
      el.churchName.textContent = "No church linked";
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
      el.churchSummary.textContent = `Current: ${state.church.name} | Join code: ${state.church.joinCode || "-"}`;
      el.churchNameInput.value = state.church.name || "";
      el.joinCodeInput.value = state.church.joinCode || "";
      el.saveChurchBtn.textContent = "Update church";
      el.churchName.textContent = state.church.name || el.churchName.textContent;
    } else {
      el.churchSummary.textContent = "No church linked yet. Create one below.";
      el.churchNameInput.value = "";
      el.joinCodeInput.value = "";
      el.saveChurchBtn.textContent = "Create church";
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
      select.innerHTML = `<option value="">${escapeHtml(placeholder)}</option>`;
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
    el.fundsBody.innerHTML = state.funds
      .map((fund) => {
        const active = !!fund.active;
        const status = active ? "active" : "inactive";
        const created = fund.createdAt || fund.created_at || "";
        const actions = canManageFunds
          ? `
              <button class="btn ghost" data-action="rename" data-id="${escapeHtml(fund.id)}" type="button">Rename</button>
              <button class="btn ghost" data-action="toggle" data-id="${escapeHtml(fund.id)}" type="button">${active ? "Disable" : "Enable"}</button>
            `
          : `<span class="meta-line">Read-only</span>`;
        return `
          <tr>
            <td>${escapeHtml(fund.name || "-")}</td>
            <td>${escapeHtml(fund.code || "-")}</td>
            <td><span class="badge ${status}">${active ? "Active" : "Inactive"}</span></td>
            <td>${escapeHtml(formatDate(created))}</td>
            <td class="actions-cell">
              ${actions}
            </td>
          </tr>
        `;
      })
      .join("");

    updateFundSelects();
  }

  async function loadTotals() {
    const data = await apiRequest("/api/admin/dashboard/totals");
    state.totals = (data && data.totals) || [];
    if (!state.totals.length) {
      renderEmpty(el.dashboardTotalsBody, 3, "No totals yet.");
      return;
    }

    el.dashboardTotalsBody.innerHTML = state.totals
      .map((row) => {
        return `
          <tr>
            <td>${escapeHtml(row.name || "-")}</td>
            <td>${escapeHtml(row.code || "-")}</td>
            <td>${escapeHtml(formatMoney(row.total))}</td>
          </tr>
        `;
      })
      .join("");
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
    const range = dashboardDateRange(state.chartDays);
    const data = await apiRequest(
      "/api/admin/dashboard/transactions/recent" +
        buildQuery({
          from: range.start.toISOString().slice(0, 10),
          to: range.end.toISOString().slice(0, 10),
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
      if (!(status === "PAID" || status === "CONFIRMED")) return;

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
    if (!homeHasGivingData(stats)) {
      el.statTodayTotal.textContent = "No data yet";
      el.statWeekTotal.textContent = "No data yet";
      el.statMonthTotal.textContent = "No data yet";
      el.statDonors.textContent = "No data yet";
      el.statTransactions.textContent = "No data yet";
      return;
    }
    el.statTodayTotal.textContent = formatMoney(stats.todayTotal);
    el.statWeekTotal.textContent = formatMoney(stats.weekTotal);
    el.statMonthTotal.textContent = formatMoney(stats.monthTotal);
    el.statDonors.textContent = String(stats.donorCount);
    el.statTransactions.textContent = String(stats.txCount);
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
    const churchName = String(state.church?.name || state.profile?.churchName || "your church").trim() || "your church";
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

    const readinessTitle = primaryService?.serviceName || "No current service";
    const readinessSummary = primaryService
      ? [primaryServiceMeta, primaryServiceStatus?.label || ""].filter(Boolean).join(" • ")
      : servicesData?.unavailable
        ? servicesData?.error || "Service readiness is unavailable right now."
        : "No current service is loaded on Home right now.";
    const readinessService = "Status";
    const readinessSchedule = primaryServiceStatus?.label || (servicesData?.unavailable ? "Unavailable" : "No service");
    const readinessStatus = (() => {
      if (primaryService?.checkInOpen) return "Check-in is live now. Keep Church Life open for the rest of the service window.";
      if (primaryService?.published === false) return "This service is still in draft. Publish it from Church Life before it starts.";
      if (primaryService?.isClosed) return "This service is closed. Open the next service in Church Life if you need to prepare ahead.";
      if (primaryService) return "This service is ready to manage from Church Life.";
      if (servicesData?.unavailable) return servicesData?.error || "Service timing is unavailable right now.";
      return "No service is scheduled yet. Create the next service in Church Life.";
    })();
    const readinessVolunteer = (() => {
      const parts = [];
      if (childrenCheckIns.length) parts.push(`${formatCount(childrenCheckIns.length)} children checked in`);
      if (followupsDue > 0) parts.push(`${formatCount(followupsDue)} follow-up item${followupsDue === 1 ? "" : "s"} open in Comms`);
      return parts.length ? `${parts.join(" • ")}.` : nextActionSummary;
    })();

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
    if (el.homeHeroTitle) el.homeHeroTitle.textContent = `Today at ${model.churchName}`;
    if (el.homeHeroContext) el.homeHeroContext.textContent = model.heroContext;
    if (el.homeHeroState) el.homeHeroState.textContent = model.heroState;
    if (el.homeHeroSummary) el.homeHeroSummary.textContent = model.heroSummary;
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
    el.homeFollowupQueue.innerHTML = model.queueItems
      .slice(0, 2)
      .map((item) => {
        const actionTarget = String(item?.actionTarget || "").trim();
        const actionLabel = homeQueueActionLabel(actionTarget);
        const content = `
          <span class="home-followup-copy">
            <strong>${escapeHtml(item.title || "Follow-up")}</strong>
            <p>${escapeHtml(item.detail || "")}</p>
          </span>
          ${actionLabel ? `<span class="home-followup-action">${escapeHtml(actionLabel)}</span>` : ""}
        `;
        if (actionTarget) {
          return `
            <button class="home-followup-item" type="button" data-home-care-action="${escapeHtml(actionTarget)}">
              ${content}
            </button>
          `;
        }
        return `
          <article class="home-followup-item">
            ${content}
          </article>
        `;
      })
      .join("");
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
      el.homeHealthSignals.innerHTML = homeGrowthUpgradeMarkup(
        "Activate Growth to unlock church health signals and trend insights on Home."
      );
      return;
    }
    if (el.homeHealthNote) {
      el.homeHealthNote.textContent = model.growthSnapshotNote;
    }
    el.homeHealthSignals.innerHTML = model.healthSignals
      .map(
        (signal) => `
          <article class="home-signal-item">
            <div class="home-signal-head">
              <span class="home-signal-label">${escapeHtml(signal.label || "Signal")}</span>
              <span class="home-signal-state">${escapeHtml(signal.state || "No data yet")}</span>
            </div>
            <p>${escapeHtml(signal.detail || "")}</p>
          </article>
        `
      )
      .join("");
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
    const rows = state.dashboardTransactions
      .filter((tx) => {
        const status = parseTransactionStatus(tx);
        return status === "PAID" || status === "CONFIRMED";
      })
      .slice(0, 10);
    if (!rows.length) {
      renderEmpty(el.dashboardRecentBody, 4, "No recent transactions yet.");
      return;
    }

    el.dashboardRecentBody.innerHTML = rows
      .map((tx) => {
        return `
          <tr>
            <td>${escapeHtml(tx.reference || "-")}</td>
            <td>${escapeHtml(formatMoney(tx.amount))}</td>
            <td>${escapeHtml(tx.fundName || tx.fundCode || "-")}</td>
            <td>${escapeHtml(formatDate(tx.createdAt || tx.created_at))}</td>
          </tr>
        `;
      })
      .join("");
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
        el.homeChartState.innerHTML = homeGrowthUpgradeMarkup(
          "Activate Growth to unlock trend insights and a calmer giving read on Home."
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
        el.homeChartState.innerHTML =
          '<div class="empty-state">No data yet. Recent generosity will appear here after the first completed gift.</div>';
      }
      return;
    }

    if (el.homeChartNote) {
      el.homeChartNote.textContent = "A restrained giving-direction view for Home. Use Finance when you need the full financial picture.";
    }
    if (el.homeChartState) {
      el.homeChartState.classList.add("hidden");
      el.homeChartState.innerHTML = "";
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
      if (!(status === "PAID" || status === "CONFIRMED")) return;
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

    el.donationChart.innerHTML = labels
      .map((key) => {
        const value = daily.get(key) || 0;
        const pct = Math.max(4, (value / max) * 100);
        const date = new Date(key + "T00:00:00");
        return `
          <div class="chart-bar" style="height:${pct}%" data-value="${escapeHtml(formatMoney(value))}">
            <span>${escapeHtml(formatDateShort(date))}</span>
          </div>
        `;
      })
      .join("");
  }

  async function loadDashboard() {
    renderSkeletonRows(el.dashboardRecentBody, 4, 5);
    renderSkeletonRows(el.dashboardTotalsBody, 3, 4);
    el.chartSkeleton.classList.remove("hidden");
    el.donationChart.classList.add("hidden");
    if (el.homeChartState) {
      el.homeChartState.classList.add("hidden");
      el.homeChartState.innerHTML = "";
    }

    await Promise.all([
      loadTotals(),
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
    el.financeRecurringResult.innerHTML = `
      <div class="finance-result-kicker">Recurring setup ready</div>
      <h3>${escapeHtml(String(recurringGiving?.fundName || result?.fund?.name || "Recurring plan").trim() || "Recurring plan")}</h3>
      <p>${escapeHtml(financeRecurringFrequencyLabel(recurringGiving?.frequency))} starting ${escapeHtml(formatDateOnly(recurringGiving?.billingDate || isoTodayLocal()))}</p>
      <p class="meta-line">Donation: ${escapeHtml(formatMoney(recurringGiving?.donationAmount || pricing?.donationAmount || 0))} | Total charged: ${escapeHtml(
        formatMoney(pricing?.totalCharged || recurringGiving?.grossAmount || 0)
      )}</p>
    `;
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
    el.financeGivingLinkResult.innerHTML = `
      <div class="finance-result-kicker">Giving link created</div>
      <h3>${escapeHtml(String(result?.fund?.name || "Giving link").trim() || "Giving link")}</h3>
      <p>${escapeHtml(amountLabel)} | Expires ${escapeHtml(formatDate(result?.givingLink?.expiresAt))}</p>
      <p class="meta-line">${escapeHtml(String(result?.shareUrl || "").trim())}</p>
    `;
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
          ? `Showing ${formatCount(donors.length)} donor record(s) from ${formatCount(state.financeDonorMeta.count || donors.length)} total.`
          : "No donor records match the current filter.";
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
        el.financeDonorsBody.innerHTML = donors
          .map(
            (row) => `
              <tr>
                <td>
                  <strong>${escapeHtml(row?.fullName || "Donor")}</strong>
                  <div class="table-note">${escapeHtml(formatContactLine(row?.email, row?.phone) || "No contact details")}</div>
                </td>
                <td>${escapeHtml(formatMoney(row?.totalGivenAmount || 0))}<div class="table-note">${escapeHtml(formatCount(row?.givingCount || 0))} gift(s)</div></td>
                <td>${escapeHtml(labelizeToken(row?.lastSource || "Unknown"))}</td>
                <td>${escapeHtml(formatDate(row?.lastGivenAt || row?.updatedAt))}</td>
              </tr>
            `
          )
          .join("");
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
        el.financeRecurringBody.innerHTML = rows
          .map((row) => {
            const status = String(row?.status || "").trim().toUpperCase() || "PENDING_SETUP";
            const canCancel = financeRecurringIsCancelable(status);
            return `
              <tr>
                <td>${escapeHtml(row?.fundName || "Fund")}<div class="table-note">${escapeHtml(row?.fundCode || "-")}</div></td>
                <td>${escapeHtml(financeRecurringFrequencyLabel(row?.frequency))}</td>
                <td><span class="badge ${statusBadgeClass(status)}">${escapeHtml(status)}</span></td>
                <td>${escapeHtml(formatDateOnly(row?.nextBillingDate || row?.billingDate))}</td>
                <td>${escapeHtml(formatMoney(row?.donationAmount || 0))}</td>
                <td class="member-actions-cell">
                  ${
                    canCancel
                      ? `<div class="actions-cell"><button class="btn ghost" type="button" data-finance-recurring-action="cancel" data-id="${escapeHtml(
                          row?.id || ""
                        )}">Cancel</button></div>`
                      : `<span class="table-note">No action</span>`
                  }
                </td>
              </tr>
            `;
          })
          .join("");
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

  function renderFinanceWorkspace(growthData, recentData) {
    const overview = growthData?.overview || {};
    const labels = growthData?.labels || {};
    const weeklyTrend = Array.isArray(growthData?.weeklyTrend) ? growthData.weeklyTrend : [];
    const recentRows = Array.isArray(recentData?.transactions) ? recentData.transactions : [];

    if (el.financeWeeksSelect) el.financeWeeksSelect.value = String(state.financeWeeks || 12);
    if (el.financeThisMonthAmount) el.financeThisMonthAmount.textContent = formatMoney(overview.thisMonthAmount || 0);
    if (el.financePreviousMonthAmount) el.financePreviousMonthAmount.textContent = formatMoney(overview.previousMonthAmount || 0);
    if (el.financeThisMonthDonors) el.financeThisMonthDonors.textContent = formatCount(overview.thisMonthDonors || 0);
    if (el.financeThisMonthTransactions) {
      el.financeThisMonthTransactions.textContent = formatCount(overview.thisMonthTransactions || 0);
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

    if (el.financeRecurringGross) {
      const recurringCount = Number(overview.activeRecurringCount || 0);
      const recurringAmount = formatMoney(overview.monthlyRecurringGross || 0);
      el.financeRecurringGross.textContent = recurringCount
        ? `Recurring monthly: ${recurringAmount} across ${formatCount(recurringCount)} active plan${
            recurringCount === 1 ? "" : "s"
          }.`
        : `Recurring monthly: ${recurringAmount}.`;
    }

    if (el.financeWeeklyTrendBody) {
      if (!weeklyTrend.length) {
        renderEmpty(
          el.financeWeeklyTrendBody,
          3,
          growthData?.unavailable
            ? growthData?.error || "Finance analytics are not available right now."
            : "No weekly giving trend yet."
        );
      } else {
        el.financeWeeklyTrendBody.innerHTML = weeklyTrend
          .map((row) => `
            <tr>
              <td>${escapeHtml(formatDateOnly(row.weekStart))}</td>
              <td>${escapeHtml(formatMoney(row.amount || 0))}</td>
              <td>${escapeHtml(formatCount(row.transactionCount || 0))}</td>
            </tr>
          `)
          .join("");
      }
    }

    if (el.financeRecentBody) {
      const recentVisible = recentRows
        .filter((row) => {
          const status = parseTransactionStatus(row);
          return status === "PAID" || status === "CONFIRMED" || status === "RECORDED" || status === "PREPARED";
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
        el.financeRecentBody.innerHTML = recentVisible
          .map((row) => {
            const status = parseTransactionStatus(row);
            return `
              <tr>
                <td>${escapeHtml(row.reference || "-")}</td>
                <td>${escapeHtml(formatMoney(row.amount || 0))}</td>
                <td><span class="badge ${statusBadgeClass(status)}">${escapeHtml(status)}</span></td>
                <td>${escapeHtml(formatDate(row.createdAt || row.created_at))}</td>
              </tr>
            `;
          })
          .join("");
      }
    }

    if (el.financeMeta) {
      const parts = [];
      if (!growthData?.unavailable) {
        parts.push(
          labels.thisMonth && labels.previousMonth
            ? `${labels.thisMonth} compared with ${labels.previousMonth}.`
            : `Showing the last ${formatCount(state.financeWeeks || 12)} weeks of giving.`
        );
      } else {
        parts.push(growthData?.error || "Advanced growth analytics are unavailable right now.");
      }
      if (recentData?.unavailable) {
        parts.push("Recent transaction activity is limited on this deploy.");
      } else {
        parts.push(`${formatCount(recentRows.length)} recent giving record(s) loaded.`);
      }
      parts.push("Use the Finance tools cards for transactions, statements, funds, and QR.");
      el.financeMeta.textContent = parts.join(" ");
    }
  }

  async function loadFinanceWorkspace() {
    if (el.financeMeta) el.financeMeta.textContent = "Loading finance overview...";
    renderSkeletonRows(el.financeWeeklyTrendBody, 3, 6);
    renderSkeletonRows(el.financeRecentBody, 4, 6);
    renderSkeletonRows(el.financeDonorsBody, 4, 4);

    const [growthData, recentData, donorsData] = await Promise.all([
      safeWorkspaceRequest(
        () => apiRequest("/api/admin/reports/digital-growth" + buildQuery({ weeks: state.financeWeeks || 12 })),
        { overview: {}, labels: {}, weeklyTrend: [] }
      ),
      safeWorkspaceRequest(
        () => apiRequest("/api/admin/dashboard/transactions/recent" + buildQuery({ limit: 8, offset: 0 })),
        { transactions: [], meta: { count: 0, returned: 0, limit: 8, offset: 0 } }
      ),
      loadFinanceDonors(),
    ]);

    renderFinanceWorkspace(growthData, recentData);
    renderFinanceDonors(donorsData);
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
      el.transactionsBody.innerHTML = rows
        .map((tx) => {
          const status = parseTransactionStatus(tx);
          const method = formatMethodDisplay(tx);
          const channel = formatChannelDisplay(tx);
          const actions = renderTransactionActions(tx);
          return `
            <tr>
              <td>${escapeHtml(tx.reference || "-")}</td>
              <td>${escapeHtml(formatMoney(tx.amount))}</td>
              <td>${renderTransactionFundDisplay(tx)}</td>
              <td>${escapeHtml(formatPayerDisplay(tx))}</td>
              <td>${escapeHtml(method)}</td>
              <td>${escapeHtml(channel)}</td>
              <td><span class="badge ${statusBadgeClass(status)}">${escapeHtml(status)}</span></td>
              <td>${escapeHtml(formatDate(tx.createdAt || tx.created_at))}</td>
              <td>${actions}</td>
            </tr>
          `;
        })
        .join("");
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

    if (el.statementByFundBody) {
      if (!byFund.length) {
        renderEmpty(el.statementByFundBody, 7, "No statement records for this period.");
      } else {
        el.statementByFundBody.innerHTML = byFund
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.fundName || row.fundCode || "-")}</td>
              <td>${escapeHtml(formatMoney(row.donationTotal))}</td>
              <td>${escapeHtml(formatMoney(row.feeTotal))}</td>
              <td>${escapeHtml(formatMoney(row.payfastFeeTotal))}</td>
              <td>${escapeHtml(formatMoney(row.netReceivedTotal))}</td>
              <td>${escapeHtml(formatMoney(row.totalCharged))}</td>
              <td>${escapeHtml(String(row.transactionCount || 0))}</td>
            </tr>
          `)
          .join("");
      }
    }

    if (el.statementByMethodBody) {
      if (!byMethod.length) {
        renderEmpty(el.statementByMethodBody, 7, "No statement records for this period.");
      } else {
        el.statementByMethodBody.innerHTML = byMethod
          .map((row) => `
            <tr>
              <td>${escapeHtml(String(row.provider || "-").toUpperCase())}</td>
              <td>${escapeHtml(formatMoney(row.donationTotal))}</td>
              <td>${escapeHtml(formatMoney(row.feeTotal))}</td>
              <td>${escapeHtml(formatMoney(row.payfastFeeTotal))}</td>
              <td>${escapeHtml(formatMoney(row.netReceivedTotal))}</td>
              <td>${escapeHtml(formatMoney(row.totalCharged))}</td>
              <td>${escapeHtml(String(row.transactionCount || 0))}</td>
            </tr>
          `)
          .join("");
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

    readStatementFiltersFromInputs();
    const query = statementQueryFromFilters(state.statementFilters);
    const data = await apiRequest("/api/admin/statements/summary" + buildQuery(query));

    const summary = data?.summary || {};
    if (el.statementDonationTotal) el.statementDonationTotal.textContent = formatMoney(summary.donationTotal || 0);
    if (el.statementFeeTotal) el.statementFeeTotal.textContent = formatMoney(summary.feeTotal || 0);
    if (el.statementPayfastFeeTotal) el.statementPayfastFeeTotal.textContent = formatMoney(summary.payfastFeeTotal || 0);
    if (el.statementNetReceivedTotal) el.statementNetReceivedTotal.textContent = formatMoney(summary.netReceivedTotal || 0);
    if (el.statementTotalCharged) el.statementTotalCharged.textContent = formatMoney(summary.totalCharged || 0);
    if (el.statementTxCount) el.statementTxCount.textContent = String(summary.transactionCount || 0);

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
      el.qrCard.innerHTML = "<p>Generate a QR code to start accepting donations quickly.</p>";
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
    el.qrCard.innerHTML = `<img src="${escapeHtml(qrImage)}" alt="Donation QR" />`;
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

  async function loadMembers() {
    state.memberRecordCache = {};
    renderSkeletonRows(el.membersBody, 5, 6);

    const query = {
      search: state.memberFilters.search || "",
      role: state.memberFilters.role || "",
      limit: Math.max(1, Math.min(200, Number(state.memberFilters.limit || 50))),
      offset: 0,
    };

    try {
      const data = await apiRequest("/api/admin/members" + buildQuery(query));
      const rows = (data && data.members) || [];
      const meta = (data && data.meta) || { count: rows.length, returned: rows.length, limit: query.limit, offset: 0 };
      state.members = rows;
      state.memberMeta = meta;

      if (!rows.length) {
        state.selectedMemberId = "";
        state.pendingMemberRecordOpen = false;
        renderEmpty(el.membersBody, 6, "No members found for current filters.");
        closeMemberRecordDialog();
        renderSelectedMemberDetail(null);
      } else {
        const canEditRoles = isChurchAdminRole(state.profile?.role);
        el.membersBody.innerHTML = rows
          .map((member) => {
            const roleLower = String(member.role || "member").toLowerCase();
            const roleClass = roleLower === "admin" ? "paid" : roleLower === "accountant" ? "pending" : "pending";
            const dateOfBirth =
              typeof member.dateOfBirth === "string"
                ? member.dateOfBirth
                : (typeof member.date_of_birth === "string" ? member.date_of_birth : "");
            const roleCell = canEditRoles
              ? `
                <select class="role-inline-select" data-member-id="${escapeHtml(member.id)}" data-member-name="${escapeHtml(member.fullName || member.email || member.phone || "member")}" data-current-role="${escapeHtml(roleLower)}" ${member.id === state.profile?.id ? "disabled" : ""}>
                  <option value="admin" ${roleLower === "admin" ? "selected" : ""}>Admin</option>
                  <option value="accountant" ${roleLower === "accountant" ? "selected" : ""}>Accountant</option>
                  <option value="member" ${roleLower === "member" ? "selected" : ""}>Member</option>
                </select>
              `
              : `<span class="badge ${roleClass}">${escapeHtml(roleLower)}</span>`;
            const memberId = String(member.memberId || member.member_id || "").trim();
            const memberKey = memberRowKey(member);
            return `
              <tr data-member-id="${escapeHtml(memberKey)}" tabindex="0" aria-selected="false">
                <td>
                  <div class="member-row-cell">
                    <strong class="member-row-name">${escapeHtml(member.fullName || "-")}</strong>
                    ${memberId ? `<div class="member-row-subline">Member ID ${escapeHtml(memberId)}</div>` : ""}
                  </div>
                </td>
                <td>${escapeHtml(member.phone || "-")}</td>
                <td>${escapeHtml(member.email || "-")}</td>
                <td>${escapeHtml(dateOfBirth || "-")}</td>
                <td>${roleCell}</td>
                <td>${escapeHtml(formatDate(member.createdAt || member.created_at))}</td>
              </tr>
            `;
          })
          .join("");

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
        ? "No members match the current filters."
        : `Showing ${rows.length} of ${Number(meta.count || rows.length)} members. Click a row to open the registered member record.`;
    } catch (err) {
      if (err.status === 404) {
        state.selectedMemberId = "";
        state.pendingMemberRecordOpen = false;
        renderEmpty(el.membersBody, 6, "Members endpoint is not enabled yet on this deploy.");
        el.memberMeta.textContent = "Members endpoint unavailable.";
        closeMemberRecordDialog();
        renderSelectedMemberDetail(null);
        return;
      }
      throw err;
    }
  }

  function memberRowKey(member) {
    return String(member?.memberPk || member?.member_pk || member?.id || "").trim();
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
      el.memberDetailBody.innerHTML =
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
      el.memberDetailBody.innerHTML = `<p class="meta-line">Loading the full registered member record...</p>`;
      return;
    }

    const basicContact = formatContactLine(row.phone, row.email);
    const basicDateOfBirth =
      typeof row.dateOfBirth === "string"
        ? row.dateOfBirth
        : (typeof row.date_of_birth === "string" ? row.date_of_birth : "");

    if (detailState?.unavailable || !detailState?.record) {
      el.memberDetailBody.classList.remove("empty-state");
      el.memberDetailBody.innerHTML = `
        <div class="people-member-detail-grid">
          <section class="people-member-detail-section">
            <h3>Member</h3>
            ${formatOperationsFollowupSummaryList([
              { label: "Member ID", value: row.memberId || "" },
              { label: "Role", value: row.role ? labelizeToken(row.role, "") : "" },
              { label: "Date of birth", value: basicDateOfBirth ? formatDateOnly(basicDateOfBirth) : "" },
              { label: "Joined", value: row.createdAt || row.created_at ? formatDate(row.createdAt || row.created_at) : "" },
            ])}
          </section>
          <section class="people-member-detail-section">
            <h3>Contact</h3>
            ${formatOperationsFollowupSummaryList([
              { label: "Primary contact", value: basicContact || "No contact details on this record" },
              { label: "Member detail", value: memberDetailUnavailableMessage(detailState?.error, "Full registered detail is unavailable right now.") },
            ])}
          </section>
        </div>
      `;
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
    const addressLine = formatOperationsFollowupAddress(profile);
    const joinDate = member.joinDate || profile.joinDate || member.createdAt || row.createdAt || row.created_at || "";
    const profileNotes = truncateWorkspaceCopy(profile.notes || "", 260);
    const ministryTags = Array.isArray(profile.ministryTags) ? profile.ministryTags : [];

    const dateOfBirthLabel = member.dateOfBirth
      ? formatDateOnly(member.dateOfBirth)
      : (basicDateOfBirth ? formatDateOnly(basicDateOfBirth) : "Not set");
    const roleLabel = member.role ? labelizeToken(member.role, "") : row.role ? labelizeToken(row.role, "") : "Member";
    const baptismStatus = String(profile.baptismStatus || "UNKNOWN").trim().toUpperCase() || "UNKNOWN";
    const notesValue = String(profile.notes || "").trim();
    const tagsValue = ministryTags.join(", ");

    el.memberDetailBody.classList.remove("empty-state");
    el.memberDetailBody.innerHTML = `
      <form class="people-member-record-form" data-member-record-form="true">
        <div class="people-member-form-grid">
          <section class="portal-form-section people-member-form-section people-member-form-section-wide">
            <div class="portal-form-section-head people-member-form-section-head">
              <div>
                <p class="meta-line">Member record</p>
                <h3>Identity and contact</h3>
              </div>
              <p class="meta-line">Role and date of birth stay read-only here. They are shown for context.</p>
            </div>
            <div class="people-member-readonly-strip">
              <div class="people-member-inline-fact"><span>Member ID</span><strong>${escapeHtml(member.memberId || row.memberId || "-")}</strong></div>
              <div class="people-member-inline-fact"><span>Role</span><strong>${escapeHtml(roleLabel || "-")}</strong></div>
              <div class="people-member-inline-fact"><span>Date of birth</span><strong>${escapeHtml(dateOfBirthLabel)}</strong></div>
            </div>
            <div class="filter-grid compact-grid people-member-form-fields">
              <label class="field">
                <span>Full name</span>
                <input name="fullName" type="text" value="${escapeHtml(member.fullName || row.fullName || "")}" required />
              </label>
              <label class="field">
                <span>Phone</span>
                <input name="phone" type="text" value="${escapeHtml(member.phone || row.phone || "")}" placeholder="0710000000" />
              </label>
              <label class="field">
                <span>Email</span>
                <input name="email" type="email" value="${escapeHtml(member.email || row.email || "")}" placeholder="member@church.org" />
              </label>
              <label class="field">
                <span>Join date</span>
                <input name="joinDate" type="date" value="${escapeHtml(toDateInputValue(joinDate))}" />
              </label>
            </div>
          </section>

          <section class="portal-form-section people-member-form-section">
            <div class="portal-form-section-head people-member-form-section-head">
              <div>
                <p class="meta-line">Household</p>
                <h3>Home details</h3>
              </div>
            </div>
            <div class="filter-grid compact-grid people-member-form-fields">
              <label class="field">
                <span>Household name</span>
                <input name="householdName" type="text" value="${escapeHtml(profile.householdName || "")}" />
              </label>
              <label class="field">
                <span>Household role</span>
                <input name="householdRole" type="text" value="${escapeHtml(profile.householdRole || "")}" placeholder="HEAD" />
              </label>
              <label class="field">
                <span>Address line 1</span>
                <input name="addressLine1" type="text" value="${escapeHtml(profile.addressLine1 || "")}" />
              </label>
              <label class="field">
                <span>Address line 2</span>
                <input name="addressLine2" type="text" value="${escapeHtml(profile.addressLine2 || "")}" />
              </label>
              <label class="field">
                <span>Suburb</span>
                <input name="suburb" type="text" value="${escapeHtml(profile.suburb || "")}" />
              </label>
              <label class="field">
                <span>City</span>
                <input name="city" type="text" value="${escapeHtml(profile.city || "")}" />
              </label>
              <label class="field">
                <span>Province</span>
                <input name="province" type="text" value="${escapeHtml(profile.province || "")}" />
              </label>
              <label class="field">
                <span>Postal code</span>
                <input name="postalCode" type="text" value="${escapeHtml(profile.postalCode || "")}" />
              </label>
              <label class="field">
                <span>Country</span>
                <input name="country" type="text" value="${escapeHtml(profile.country || "")}" />
              </label>
            </div>
          </section>

          <section class="portal-form-section people-member-form-section">
            <div class="portal-form-section-head people-member-form-section-head">
              <div>
                <p class="meta-line">Contacts</p>
                <h3>Additional details</h3>
              </div>
            </div>
            <div class="filter-grid compact-grid people-member-form-fields">
              <label class="field">
                <span>WhatsApp number</span>
                <input name="whatsappNumber" type="text" value="${escapeHtml(profile.whatsappNumber || "")}" />
              </label>
              <label class="field">
                <span>Alternate phone</span>
                <input name="alternatePhone" type="text" value="${escapeHtml(profile.alternatePhone || "")}" />
              </label>
              <label class="field">
                <span>Occupation</span>
                <input name="occupation" type="text" value="${escapeHtml(profile.occupation || "")}" />
              </label>
              <label class="field">
                <span>Emergency contact name</span>
                <input name="emergencyContactName" type="text" value="${escapeHtml(profile.emergencyContactName || "")}" />
              </label>
              <label class="field">
                <span>Emergency contact phone</span>
                <input name="emergencyContactPhone" type="text" value="${escapeHtml(profile.emergencyContactPhone || "")}" />
              </label>
              <label class="field">
                <span>Emergency contact relation</span>
                <input name="emergencyContactRelation" type="text" value="${escapeHtml(profile.emergencyContactRelation || "")}" />
              </label>
            </div>
          </section>

          <section class="portal-form-section people-member-form-section">
            <div class="portal-form-section-head people-member-form-section-head">
              <div>
                <p class="meta-line">Church profile</p>
                <h3>Membership details</h3>
              </div>
            </div>
            <div class="filter-grid compact-grid people-member-form-fields">
              <label class="field">
                <span>Baptism status</span>
                <select name="baptismStatus">
                  <option value="UNKNOWN" ${baptismStatus === "UNKNOWN" ? "selected" : ""}>Unknown</option>
                  <option value="YES" ${baptismStatus === "YES" ? "selected" : ""}>Yes</option>
                  <option value="NO" ${baptismStatus === "NO" ? "selected" : ""}>No</option>
                </select>
              </label>
              <label class="field">
                <span>Ministry tags</span>
                <input name="ministryTags" type="text" value="${escapeHtml(tagsValue)}" placeholder="ushers, choir, youth" />
              </label>
              <label class="field field-checkbox">
                <input name="consentData" type="checkbox" ${profile.consentData ? "checked" : ""} />
                <span>Data consent</span>
              </label>
              <label class="field field-checkbox">
                <input name="consentContact" type="checkbox" ${profile.consentContact ? "checked" : ""} />
                <span>Contact consent</span>
              </label>
              <label class="field people-member-form-notes">
                <span>Notes</span>
                <textarea name="notes" rows="5" placeholder="Member notes, pastoral context, or registration detail">${escapeHtml(notesValue)}</textarea>
              </label>
            </div>
          </section>

          <section class="portal-form-section people-member-detail-section people-member-detail-section-wide">
            <div class="portal-form-section-head people-member-form-section-head">
              <div>
                <p class="meta-line">Household and family</p>
                <h3>Household children</h3>
              </div>
              <button type="button" class="btn ghost people-member-section-action" data-member-children-action="open">Open Children&apos;s Church</button>
            </div>
            <p class="meta-line">These are household child profiles linked to this member as parent or guardian.</p>
            <div class="people-member-detail-stack">
              <div>
                ${formatPeopleMemberChildren(children)}
              </div>
              <div>
                <p class="meta-line">Relationships</p>
                ${formatOperationsFollowupRelationships(relationships)}
              </div>
            </div>
          </section>

          <section class="portal-form-section people-member-detail-section">
            <h3>Recent activity</h3>
            ${formatOperationsFollowupActivity(record)}
          </section>
        </div>

        <div class="people-member-form-actions">
          <button type="reset" class="btn ghost">Reset</button>
          <button type="submit" class="btn primary" data-member-save-btn="true">Save member record</button>
        </div>
      </form>
    `;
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
      if (nextAction === "PAYFAST_CHECKOUT") label = "Continue activation";
      if (nextAction === "UPDATE_PAYMENT") label = "Update Growth payment";
      if (nextAction === "RENEW") label = "Renew ChurPay Growth";
      if (nextAction === "NONE") label = "Growth is active";
      el.requestGrowthActivationBtn.textContent = label;
      el.requestGrowthActivationBtn.disabled = !isChurchAdminRole(state.profile?.role) || nextAction === "NONE";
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
        };
      })
      .filter((row) => row.serviceDate || row.totalAttendance !== null)
      .sort((left, right) => String(right?.serviceDate || "").localeCompare(String(left?.serviceDate || "")));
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

  function renderOperationsTrendChart(historyRows = []) {
    if (!el.operationsTrendChart) return;
    const chartRows = historyRows
      .filter((row) => Number.isFinite(Number(row?.totalAttendance)))
      .slice(0, 6)
      .reverse();

    if (!chartRows.length) {
      el.operationsTrendChart.className = "empty-state";
      el.operationsTrendChart.textContent = "No attendance history yet";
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

    el.operationsTrendChart.className = "";
    el.operationsTrendChart.innerHTML = `
      <svg viewBox="0 0 ${width} ${height}" width="100%" height="160" role="img" aria-label="Attendance trend for the last ${chartRows.length} services">
        <line x1="${padX}" y1="${height - padBottom}" x2="${width - padX}" y2="${height - padBottom}" stroke="${axisColor}" stroke-width="1" />
        <polyline fill="none" stroke="#0ea5a3" stroke-width="3" stroke-linecap="round" stroke-linejoin="round" points="${pointList}" />
        ${points
          .map(
            (point) => `
              <circle cx="${point.x}" cy="${point.y}" r="4" fill="${pointFill}" stroke="#0ea5a3" stroke-width="2"></circle>
              <text x="${point.x}" y="${height - 12}" text-anchor="middle" font-size="10" fill="${labelColor}">${escapeHtml(
                formatDateShort(point.row?.serviceDate)
              )}</text>
            `
          )
          .join("")}
      </svg>
      <p class="meta-line">Last ${formatCount(chartRows.length)} recorded service${chartRows.length === 1 ? "" : "s"}.</p>
    `;
  }

  function renderOperationsOverview(overviewData, followupsData, attendanceData, servicesData = {}) {
    const attention = overviewData?.attention || {};
    const snapshot = overviewData?.snapshot || {};
    const followups = Array.isArray(followupsData?.followups) ? followupsData.followups : [];
    const historyRows = operationsAttendanceHistoryRows(attendanceData, overviewData);
    const currentRow = historyRows[0] || null;
    const previousRow = historyRows[1] || null;
    const visitorFollowups = operationsVisitorFollowupRows(followups);
    const openCareRows = followups.filter((row) => !isDoneLikeStatus(row?.status));
    const primaryService = pickHomePrimaryService(servicesData);
    const primaryServiceStatus = primaryService ? churchLifeServiceStatus(primaryService) : null;
    const attendanceValue =
      currentRow?.totalAttendance != null
        ? currentRow.totalAttendance
        : !overviewData?.unavailable && Number(snapshot?.attendanceThisSunday || 0) > 0
          ? Number(snapshot.attendanceThisSunday || 0)
          : null;
    const childrenValue = currentRow?.childrenCount != null ? currentRow.childrenCount : null;
    const firstTimeVisitorsValue =
      currentRow?.firstTimeGuests != null
        ? currentRow.firstTimeGuests
        : !overviewData?.unavailable && attention.firstTimeGuests != null
          ? Number(attention.firstTimeGuests || 0)
          : null;
    const visitorFollowupsValue = followupsData?.unavailable ? null : visitorFollowups.length;

    if (el.operationsAttendance) el.operationsAttendance.textContent = operationsMetricDisplay(attendanceValue);
    if (el.operationsAttendanceDelta) {
      el.operationsAttendanceDelta.textContent = operationsDeltaLabel(attendanceValue, previousRow?.totalAttendance);
    }
    if (el.operationsChildren) el.operationsChildren.textContent = operationsMetricDisplay(childrenValue);
    if (el.operationsChildrenDelta) {
      el.operationsChildrenDelta.textContent = operationsDeltaLabel(childrenValue, previousRow?.childrenCount);
    }
    if (el.operationsVisitors) el.operationsVisitors.textContent = operationsMetricDisplay(firstTimeVisitorsValue);
    if (el.operationsVisitorsDelta) {
      el.operationsVisitorsDelta.textContent = operationsDeltaLabel(firstTimeVisitorsValue, previousRow?.firstTimeGuests);
    }
    if (el.operationsVisitorFollowups) {
      el.operationsVisitorFollowups.textContent = operationsMetricDisplay(visitorFollowupsValue);
    }
    if (el.operationsVisitorFollowupsMeta) {
      el.operationsVisitorFollowupsMeta.textContent = followupsData?.unavailable
        ? followupsData?.error || "Visitor follow-up state is unavailable right now."
        : visitorFollowupsValue == null
          ? "Open visitor calls will show here"
          : visitorFollowupsValue === 0
            ? "No open visitor follow-ups right now"
            : "Visitor calls still waiting for a response";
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
        note = "Check-in is already live. Open the door desk or kids desk now to keep the service moving.";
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
        ? "Open door desk"
        : primaryService
          ? "Manage service"
          : "Create service";
    }
    if (el.operationsOverviewSecondaryBtn) {
      el.operationsOverviewSecondaryBtn.dataset.action = "attendance";
      el.operationsOverviewSecondaryBtn.textContent = "Open attendance";
    }
    if (el.operationsOverviewActionsMeta) {
      el.operationsOverviewActionsMeta.textContent = followupsData?.unavailable
        ? "Choose the next ministry task, then open the matching workspace."
        : `${formatCount(openCareRows.length)} open care item(s) and ${formatCount(visitorFollowups.length)} visitor follow-up item(s) are visible right now.`;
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
      el.operationsOverviewCareBtn.textContent = openCareRows.length > 0 ? "Review Care" : "Open Care";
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
        ? followupsData?.error || "Care queue is unavailable right now."
        : openCareRows.length > 0
          ? `${formatCount(openCareRows.length)} care item(s) still need a response. Use Care for context and Comms for live follow-up work.`
          : "Use Care for ministry context and Comms for the live follow-up queue.";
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
        parts.push(primaryService?.serviceName ? `${primaryService.serviceName} is the next active service in Church Life.` : "Start with the next live church task.");
        if (firstTimeVisitorsValue == null) {
          parts.push("Visitor activity will appear here once attendance is recorded.");
        } else if (visitorFollowupsValue == null) {
          parts.push(`${formatCount(firstTimeVisitorsValue)} first-time visitor(s) were recorded, but follow-up state is unavailable right now.`);
        } else {
          parts.push(
            `${formatCount(firstTimeVisitorsValue)} first-time visitor(s) recorded, ${formatCount(
              visitorFollowupsValue
            )} still need follow-up.`
          );
        }
        parts.push(
          `Giving health: ${String(snapshot.givingHealth || "stable").toLowerCase()}. 4-week retention: ${Math.round(
            Number(overviewData?.trend?.retention4w || 0) * 100
          )}%.`
        );
      }
      if (followupsData?.unavailable) parts.push("Care queue is limited on this deploy.");
      el.operationsMeta.textContent = parts.join(" ");
    }

    renderOperationsTrendChart(historyRows);

    if (el.operationsTrendBody) {
      if (!historyRows.length) {
        renderEmpty(el.operationsTrendBody, 2, "No attendance history yet.");
      } else {
        el.operationsTrendBody.innerHTML = historyRows
          .slice(0, 6)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.serviceName || "Recorded service")}<div class="table-note">${escapeHtml(
                formatDateOnly(row.serviceDate)
              )}</div></td>
              <td>${escapeHtml(operationsMetricDisplay(row.totalAttendance))}</td>
            </tr>
          `)
          .join("");
      }
    }

    if (el.operationsQueueBody) {
      if (!openCareRows.length) {
        renderEmpty(
          el.operationsQueueBody,
          3,
          followupsData?.unavailable ? followupsData?.error || "Care queue is unavailable." : "No follow-ups due right now."
        );
      } else {
        el.operationsQueueBody.innerHTML = openCareRows
          .slice(0, 8)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.title || row.personName || row.visitorName || "Follow-up")}</td>
              <td><span class="badge ${workspaceBadgeClass(row.status)}">${escapeHtml(String(row.status || "OPEN"))}</span></td>
              <td>${escapeHtml(formatDateOnly(row.dueAt || row.createdAt))}</td>
            </tr>
          `)
          .join("");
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
    const options = [
      `<option value="">No linked service</option>`,
      ...rows.map((row) => {
        const id = String(row?.id || "").trim();
        const labelBits = [String(row?.serviceName || "Service").trim() || "Service"];
        if (row?.serviceDate) labelBits.push(formatDateOnly(row.serviceDate));
        if (row?.campusName) labelBits.push(row.campusName);
        return `<option value="${escapeHtml(id)}">${escapeHtml(labelBits.join(" | "))}</option>`;
      }),
    ];
    el.operationsAttendanceServiceSelect.innerHTML = options.join("");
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

    state.operationsAttendanceRows = rows;
    state.operationsAttendanceSummary = summary;
    if (services.length) {
      state.operationsServiceRows = [...services];
    }

    renderOperationsAttendanceServiceOptions(services);
    syncOperationsAttendanceFromService({ forceDate: !String(el.operationsAttendanceDateInput?.value || "").trim() });

    if (el.operationsAttendanceTracked) {
      el.operationsAttendanceTracked.textContent = operationsAttendanceStatDisplay(
        summary?.servicesTracked ?? rows.length,
        { hasData }
      );
    }
    if (el.operationsAttendanceAverage) {
      el.operationsAttendanceAverage.textContent = operationsAttendanceStatDisplay(summary?.avgLast8Services, {
        hasData,
        decimals: 1,
      });
    }
    if (el.operationsAttendancePeak) {
      el.operationsAttendancePeak.textContent = operationsAttendanceStatDisplay(summary?.peakAttendance, { hasData });
    }
    if (el.operationsAttendanceLatest) {
      el.operationsAttendanceLatest.textContent = operationsAttendanceLatestLabel(summary, hasData);
    }

    if (el.operationsAttendanceMeta) {
      if (attendanceData?.unavailable) {
        el.operationsAttendanceMeta.textContent = attendanceData?.error || "Attendance tracking is unavailable right now.";
      } else if (!hasData) {
        el.operationsAttendanceMeta.textContent = "No attendance history yet. Record the latest service totals here to build trend context.";
      } else {
        el.operationsAttendanceMeta.textContent = `${formatCount(
          Number(summary?.servicesTracked || rows.length || 0)
        )} service record(s) tracked. Latest service: ${operationsAttendanceLatestLabel(summary, true)}.`;
      }
    }

    if (el.operationsAttendanceHistoryBody) {
      if (!rows.length) {
        renderEmpty(
          el.operationsAttendanceHistoryBody,
          9,
          attendanceData?.unavailable ? attendanceData?.error || "Attendance history is unavailable." : "No attendance history yet."
        );
      } else {
        el.operationsAttendanceHistoryBody.innerHTML = rows
          .slice(0, 16)
          .map((row) => `
            <tr>
              <td>${escapeHtml(formatDateOnly(row?.serviceDate))}</td>
              <td>${escapeHtml(row?.serviceName || "No linked service")}</td>
              <td>${escapeHtml(formatCount(row?.totalAttendance || 0))}</td>
              <td>${escapeHtml(formatCount(row?.adultsCount || 0))}</td>
              <td>${escapeHtml(formatCount(row?.youthCount || 0))}</td>
              <td>${escapeHtml(formatCount(row?.childrenCount || 0))}</td>
              <td>${escapeHtml(formatCount(row?.firstTimeGuests || 0))}</td>
              <td>${escapeHtml(row?.notes || "-")}</td>
              <td>${escapeHtml(formatDate(row?.updatedAt || row?.createdAt))}</td>
            </tr>
          `)
          .join("");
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
      await apiRequest("/api/admin/operations/attendance", {
        method: "POST",
        body,
      });
      toast("Attendance saved.", "success");
      resetOperationsAttendanceForm();
      await loadOperationsWorkspace({ view: "attendance" });
    } finally {
      setBusy(submitter, false, "Saving...", "Save attendance");
    }
  }

  function renderOperationsInsights(insightsData) {
    const overview = insightsData?.overview || {};
    const weeklyTrend = Array.isArray(insightsData?.weeklyTrend) ? insightsData.weeklyTrend : [];
    const atRiskMembers = Array.isArray(insightsData?.atRiskMembers) ? insightsData.atRiskMembers : [];
    const currentWeek = weeklyTrend.length ? weeklyTrend[weeklyTrend.length - 1] : null;
    const previousWeek = weeklyTrend.length > 1 ? weeklyTrend[weeklyTrend.length - 2] : null;
    const attendanceDelta = calculatePercentDelta(currentWeek?.uniqueAttendees || 0, previousWeek?.uniqueAttendees || 0);

    if (el.operationsInsightsAttendees) {
      el.operationsInsightsAttendees.textContent = formatCount(currentWeek?.uniqueAttendees || overview.uniqueAttendees || 0);
    }
    if (el.operationsInsightsFirstTime) {
      el.operationsInsightsFirstTime.textContent = formatCount(currentWeek?.firstTimeVisitors || overview.firstTimeVisitors || 0);
    }
    if (el.operationsInsightsReturning) {
      el.operationsInsightsReturning.textContent = formatCount(currentWeek?.returningVisitors || overview.returningVisitors || 0);
    }
    if (el.operationsInsightsAttendanceDelta) {
      el.operationsInsightsAttendanceDelta.textContent = attendanceDelta === null ? "n/a" : formatPercentChange(attendanceDelta);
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
        parts.push(`Last ${formatCount(overview.weeks || 8)} week(s) loaded.`);
        parts.push(`Retention: ${Number(overview.retentionRatePct || 0).toFixed(1)}%.`);
        parts.push(`${formatCount(atRiskMembers.length)} at-risk member(s) flagged.`);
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
      } else if (Number(currentWeek?.firstTimeVisitors || 0) > 0) {
        title = "New people arrived this week";
        meta = "Comms should pick up the visitor side quickly so first-time guests are not left waiting.";
        context = `${formatCount(currentWeek?.firstTimeVisitors || 0)} first-time visitor(s) and ${formatCount(currentWeek?.returningVisitors || 0)} returning guest(s) this week.`;
        badgeLabel = "Comms ready";
        badgeClass = "paid";
      } else if (weeklyTrend.length) {
        title = "Growth looks steady this week";
        meta = "Keep an eye on recent services here, then move into Care only when a real signal needs follow-up.";
        context = `${formatCount(currentWeek?.uniqueAttendees || 0)} attendees and ${Number(currentWeek?.donorParticipationRatePct || 0).toFixed(1)}% donor participation this week.`;
        badgeLabel = "Steady week";
        badgeClass = "paid";
      }
      if (el.operationsInsightsFocusTitle) el.operationsInsightsFocusTitle.textContent = title;
      if (el.operationsInsightsFocusMeta) el.operationsInsightsFocusMeta.textContent = meta;
      if (el.operationsInsightsFocusContext) el.operationsInsightsFocusContext.textContent = context;
      if (el.operationsInsightsFocusBadge) {
        el.operationsInsightsFocusBadge.className = `badge ${badgeClass}`;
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
        el.operationsInsightsTrendBody.innerHTML = weeklyTrend
          .slice(-8)
          .reverse()
          .map((row) => `
            <tr>
              <td>${escapeHtml(formatDateOnly(row.weekStart))}</td>
              <td>${escapeHtml(formatCount(row.uniqueAttendees || 0))}</td>
              <td>${escapeHtml(formatCount(row.firstTimeVisitors || 0))}</td>
              <td>${escapeHtml(formatCount(row.donorCount || 0))}</td>
              <td>${escapeHtml(formatMoney(row.givingAmount || 0))}</td>
            </tr>
          `)
          .join("");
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
        el.operationsInsightsRiskBody.innerHTML = atRiskMembers
          .slice(0, 8)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.fullName || row.memberId || "Member")}</td>
              <td>${escapeHtml(formatDateOnly(row.lastServiceDate))}</td>
              <td>${escapeHtml(`${Number(row.attendanceDropPct || 0).toFixed(0)}%`)}</td>
              <td><span class="badge ${riskBadgeClass(row.riskBand)}">${escapeHtml(String(row.riskBand || "LOW"))}</span></td>
            </tr>
          `)
          .join("");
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
        parts.push("Choose the service, then use the desk that matches the task.");
      }
      el.operationsServicesMeta.textContent = parts.join(" ");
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
          7,
          servicesData?.unavailable ? servicesData?.error || "Services are unavailable." : "No services available yet."
        );
      } else {
        el.operationsServicesBody.innerHTML = orderedRows
          .map((row) => {
            const serviceStatus = churchLifeServiceStatus(row);
            const connectGroupManaged = isConnectGroupServiceRow(row);
            const checkInDisabledReason =
              row?.published === false
                ? "Publish this service to enable check-in."
                : row?.isClosed
                  ? "Closed services are read-only."
                  : "";
            const actionButtons = connectGroupManaged
              ? `<span class="table-note">Managed in Groups</span>`
              : `
                <div class="actions-cell">
                  ${
                    checkInDisabledReason
                      ? ""
                      : `
                        <button class="btn ghost" type="button" data-service-action="member" data-id="${escapeHtml(row.id)}">Door member</button>
                        <button class="btn ghost" type="button" data-service-action="visitor" data-id="${escapeHtml(row.id)}">Door visitor</button>
                      `
                  }
                  <button class="btn ghost" type="button" data-service-action="edit" data-id="${escapeHtml(row.id)}">Edit</button>
                  <button class="btn ghost" type="button" data-service-action="stream" data-id="${escapeHtml(row.id)}">Stream</button>
                </div>
                ${checkInDisabledReason ? `<span class="table-note">${escapeHtml(checkInDisabledReason)}</span>` : ""}
              `;
            return `
              <tr>
                <td>${escapeHtml(row.serviceName || "Service")}</td>
                <td>${escapeHtml(formatDateOnly(row.serviceDate))}</td>
                <td>${escapeHtml(row.campusName || "Main / Unassigned")}</td>
                <td><span class="badge ${workspaceBadgeClass(serviceStatus.tone)}">${escapeHtml(serviceStatus.label)}</span></td>
                <td>${escapeHtml(formatCount(row.checkInsCount || 0))}</td>
                <td>${escapeHtml(formatCount(row.childrenCheckInsCount || 0))}</td>
                <td class="member-actions-cell">${actionButtons}</td>
              </tr>
            `;
          })
          .join("");
      }
    }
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
    const text = String(value || "").trim();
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
      el.operationsFollowupDetailBody.innerHTML =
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
      el.operationsFollowupDetailBody.innerHTML = `<p class="meta-line">Loading member detail...</p>`;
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
      el.operationsFollowupDetailBody.innerHTML = `
        <div class="operations-followup-detail-grid">
          <section class="operations-followup-detail-section">
            <h3>Visitor</h3>
            ${formatOperationsFollowupSummaryList([
              { label: "Name", value: row?.visitorName || row?.personName || "Visitor" },
              { label: "Contact", value: baseContact || "No contact details on this record" },
              { label: "Date of birth", value: row?.visitorDateOfBirth ? formatDateOnly(row.visitorDateOfBirth) : "" },
            ])}
          </section>
          <section class="operations-followup-detail-section">
            <h3>Visit context</h3>
            ${formatOperationsFollowupSummaryList([
              { label: "Address", value: row?.visitorAddress || "" },
              { label: "Came with", value: row?.visitorCameWith || "" },
              { label: "Heard about us via", value: row?.visitorHeardAbout || "" },
              { label: "Service", value: contextLine || "" },
            ])}
          </section>
          <section class="operations-followup-detail-section operations-followup-detail-section-wide">
            <h3>Care context</h3>
            ${formatOperationsFollowupSummaryList([
              { label: "Title", value: row?.title || formatFollowupTypeLabel(row?.followupType) },
              { label: "Assigned to", value: row?.assignedMemberName || "Unassigned" },
              { label: "Notes", value: notesLine || "No notes on this follow-up yet." },
            ])}
          </section>
        </div>
      `;
      return;
    }

    if (detailState?.unavailable || !detailState?.record) {
      el.operationsFollowupDetailBody.classList.remove("empty-state");
      el.operationsFollowupDetailBody.innerHTML = `
        <div class="operations-followup-detail-grid">
          <section class="operations-followup-detail-section">
            <h3>Member</h3>
            ${formatOperationsFollowupSummaryList([
              { label: "Member ID", value: row?.memberId || "" },
              { label: "Contact", value: baseContact || "No contact details available in this role" },
              { label: "Service", value: contextLine || "" },
            ])}
          </section>
          <section class="operations-followup-detail-section operations-followup-detail-section-wide">
            <h3>Care context</h3>
            ${formatOperationsFollowupSummaryList([
              { label: "Title", value: row?.title || formatFollowupTypeLabel(row?.followupType) },
              { label: "Assigned to", value: row?.assignedMemberName || "Unassigned" },
              { label: "Notes", value: notesLine || "No notes on this follow-up yet." },
              { label: "Member detail", value: memberDetailUnavailableMessage(detailState?.error, "Full member profile is unavailable right now.") },
            ])}
          </section>
        </div>
      `;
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
    el.operationsFollowupDetailBody.innerHTML = `
      <div class="operations-followup-detail-grid">
        <section class="operations-followup-detail-section">
          <h3>Member</h3>
          ${formatOperationsFollowupSummaryList([
            { label: "Member ID", value: member.memberId || row?.memberId || "" },
            { label: "Role", value: member.role ? labelizeToken(member.role, "") : "" },
            { label: "Date of birth", value: member.dateOfBirth ? formatDateOnly(member.dateOfBirth) : "" },
            { label: "Household", value: householdLine || "" },
          ])}
        </section>
        <section class="operations-followup-detail-section">
          <h3>Contact</h3>
          ${formatOperationsFollowupSummaryList([
            { label: "Primary contact", value: contactLine || baseContact || "No contact details on record" },
            { label: "WhatsApp / alternate", value: extendedContactLine || "" },
            { label: "Emergency contact", value: formatContactLine(profile.emergencyContactName, profile.emergencyContactPhone) || "" },
          ])}
        </section>
        <section class="operations-followup-detail-section">
          <h3>Location</h3>
          ${formatOperationsFollowupSummaryList([
            { label: "Address", value: addressLine || "No address on record" },
            { label: "Area", value: joinWorkspaceBits([profile.suburb || "", profile.city || "", profile.province || ""]) || "" },
          ])}
        </section>
        <section class="operations-followup-detail-section">
          <h3>Family</h3>
          ${formatOperationsFollowupChildren(children)}
          ${formatOperationsFollowupRelationships(relationships)}
        </section>
        <section class="operations-followup-detail-section">
          <h3>Care context</h3>
          ${formatOperationsFollowupSummaryList([
            { label: "Title", value: row?.title || formatFollowupTypeLabel(row?.followupType) },
            { label: "Assigned to", value: row?.assignedMemberName || "Unassigned" },
            { label: "Service", value: contextLine || "" },
            { label: "Notes", value: notesLine || "No notes on this follow-up yet." },
          ])}
        </section>
        <section class="operations-followup-detail-section">
          <h3>Recent activity</h3>
          ${formatOperationsFollowupActivity(record)}
        </section>
      </div>
    `;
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
    el.operationsFollowupMembersBody.innerHTML = memberRows
      .slice(0, 18)
      .map((row) => {
        const nextDue = row.nextDueAt ? formatDate(row.nextDueAt) : "No due date";
        const metaLine = joinWorkspaceBits([
          row.memberId ? `Member ID ${row.memberId}` : "",
          row.urgentCount > 0 ? `${formatCount(row.urgentCount)} urgent` : "",
        ]);
        return `
          <tr data-followup-member-key="${escapeHtml(row.key)}" tabindex="0" aria-selected="false">
            <td>
              <div class="followup-queue-cell">
                <strong class="followup-queue-name">${escapeHtml(row.personName || "Member")}</strong>
                ${metaLine ? `<div class="followup-queue-subline">${escapeHtml(metaLine)}</div>` : ""}
              </div>
            </td>
            <td>${escapeHtml(row.contactLine || "No contact details")}</td>
            <td>${escapeHtml(formatCount(row.openCount || 0))}</td>
            <td>${escapeHtml(nextDue)}</td>
          </tr>
        `;
      })
      .join("");
    updateOperationsFollowupMemberSelection();
  }

  function renderOperationsFollowups(followupsData, autoPreviewData) {
    const followups = Array.isArray(followupsData?.followups) ? followupsData.followups : [];
    const openRows = followups.filter((row) => !isDoneLikeStatus(row.status));
    const urgentRows = openRows.filter((row) => ["URGENT", "HIGH"].includes(String(row?.priority || "").toUpperCase()));
    const mineRows = openRows.filter((row) => String(row?.assignedMemberId || "") === String(state.profile?.id || ""));
    const previewRows = [
      ...(Array.isArray(autoPreviewData?.firstTimeVisitors) ? autoPreviewData.firstTimeVisitors.map((row) => ({ rule: "First-time", ...row })) : []),
      ...(Array.isArray(autoPreviewData?.missedThreeWeeks) ? autoPreviewData.missedThreeWeeks.map((row) => ({ rule: "Missed 3 weeks", ...row })) : []),
      ...(Array.isArray(autoPreviewData?.atRiskPredicted) ? autoPreviewData.atRiskPredicted.map((row) => ({ rule: "At risk", ...row })) : []),
    ];

    if (el.operationsFollowupsOpen) el.operationsFollowupsOpen.textContent = formatCount(openRows.length);
    if (el.operationsFollowupsUrgent) el.operationsFollowupsUrgent.textContent = formatCount(urgentRows.length);
    if (el.operationsFollowupsMine) el.operationsFollowupsMine.textContent = formatCount(mineRows.length);

    if (el.operationsFollowupsMeta) {
      el.operationsFollowupsMeta.textContent = followupsData?.unavailable
        ? followupsData?.error || "Follow-ups are unavailable right now."
        : !followups.length
          ? isCommunicationsTab()
            ? "The follow-up queue is clear right now."
            : "No care follow-up tasks are waiting right now."
          : isCommunicationsTab()
            ? `${formatCount(openRows.length)} open task(s), ${formatCount(urgentRows.length)} urgent, and ${formatCount(mineRows.length)} assigned to you.`
            : `${formatCount(openRows.length)} open care task(s), ${formatCount(urgentRows.length)} urgent, and ${formatCount(mineRows.length)} assigned to you. Open Comms for visitor follow-up execution.`;
    }

    if (el.operationsFollowupsBody) {
      if (!followups.length) {
        state.operationsFollowupRows = [];
        state.operationsFollowupSelectedId = "";
        renderEmpty(
          el.operationsFollowupsBody,
          5,
          followupsData?.unavailable
            ? followupsData?.error || "Follow-ups are unavailable."
            : isCommunicationsTab()
              ? "No follow-up tasks waiting right now."
            : "No care follow-ups waiting right now."
        );
        renderOperationsFollowupDetail(null);
      } else {
        state.operationsFollowupRows = followups.slice();
        const selectionStillValid = followups.some((row) => String(row?.id || "") === String(state.operationsFollowupSelectedId || ""));
        if (!selectionStillValid) {
          state.operationsFollowupSelectedId = String(followups[0]?.id || "");
        }
        el.operationsFollowupsBody.innerHTML = followups
          .slice(0, 12)
          .map((row) => {
            const title = row.title || row.personName || row.visitorName || "Follow-up";
            const personName = row.personName || row.visitorName || row.memberId || "Member";
            const dueState = formatFollowupDueState(row.dueAt, row.status);
            const dueDate = row.dueAt ? formatDate(row.dueAt) : formatDate(row.createdAt);
            const contactLine = row?.isVisitorProfile
              ? formatContactLine(row?.visitorContact)
              : formatContactLine(row?.memberPhone, row?.memberEmail);
            const contextLine = joinWorkspaceBits([
              row.memberId ? `Member ID ${row.memberId}` : "",
              row.serviceName || "",
              row.campusName || "",
              row.serviceDate ? formatDateOnly(row.serviceDate) : "",
            ]);
            const notesLine = truncateWorkspaceCopy(row.notes || "");
            return `
              <tr data-followup-id="${escapeHtml(String(row?.id || ""))}" tabindex="0" aria-selected="${String(row?.id || "") === String(state.operationsFollowupSelectedId || "") ? "true" : "false"}">
                <td>
                  <div class="followup-queue-cell">
                    <div class="followup-queue-main">
                      <strong class="followup-queue-title">${escapeHtml(title)}</strong>
                      <div class="followup-queue-tags">
                        <span class="badge ${workspaceBadgeClass(row.priority || "MEDIUM")}">${escapeHtml(String(row.priority || "MEDIUM"))}</span>
                        <span class="followup-queue-pill">${escapeHtml(formatFollowupTypeLabel(row.followupType))}</span>
                      </div>
                    </div>
                  </div>
                </td>
                <td>
                  <div class="followup-queue-cell">
                    <strong class="followup-queue-name">${escapeHtml(personName)}</strong>
                    <div class="followup-queue-subline">${escapeHtml(followupAudienceLabel(row))}</div>
                    ${
                      contactLine
                        ? `<div class="followup-queue-contact">${escapeHtml(contactLine)}</div>`
                        : ""
                    }
                    ${
                      notesLine
                        ? `<div class="followup-queue-note">${escapeHtml(notesLine)}</div>`
                        : ""
                    }
                  </div>
                </td>
                <td>
                  <div class="followup-queue-cell">
                    <strong class="followup-queue-name">${escapeHtml(row.assignedMemberName || "Unassigned")}</strong>
                    <div class="followup-queue-subline">${escapeHtml(followupTaskSummary(row))}</div>
                  </div>
                </td>
                <td>
                  <div class="followup-queue-cell">
                    <span class="badge ${workspaceBadgeClass(row.status)}">${escapeHtml(String(row.status || "OPEN"))}</span>
                    <div class="followup-queue-subline">${escapeHtml(formatFollowupTypeLabel(row.followupType))}</div>
                  </div>
                </td>
                <td>
                  <div class="followup-queue-cell">
                    <strong class="followup-queue-due followup-queue-due-${escapeHtml(dueState.tone)}">${escapeHtml(dueState.label)}</strong>
                    <div class="followup-queue-subline">${escapeHtml(dueDate)}</div>
                    ${
                      contextLine
                        ? `<div class="followup-queue-context">${escapeHtml(contextLine)}</div>`
                        : ""
                    }
                  </div>
                </td>
              </tr>
            `;
          })
          .join("");
        updateOperationsFollowupRowSelection();
        void syncOperationsFollowupDetail();
      }
    }

    renderOperationsFollowupMemberList(followupsData, followups);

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
        el.operationsAutoFollowupsBody.innerHTML = previewRows
          .slice(0, 12)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.rule || "Rule")}</td>
              <td>${escapeHtml(row.fullName || row.memberId || "Member")}</td>
              <td>${escapeHtml(formatContactLine(row.phone, row.email) || "-")}</td>
              <td>${escapeHtml(formatDateOnly(row.firstServiceDate || row.lastServiceDate || row.predictedAt || row.scoredAt))}</td>
            </tr>
          `)
          .join("");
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
        el.operationsPrayerBody.innerHTML = prayerRequests
          .slice(0, 12)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.subject || row.memberName || "Prayer request")}</td>
              <td>${escapeHtml(row.memberName || row.memberId || "Member")}</td>
              <td>${escapeHtml(row.assignedToUserName || row.assignedTeam || "Unassigned")}</td>
              <td><span class="badge ${workspaceBadgeClass(row.status)}">${escapeHtml(String(row.status || "NEW"))}</span></td>
            </tr>
          `)
          .join("");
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
    el.operationsEventPosterPreview.innerHTML = `<img src="${escapeHtml(previewSrc)}" alt="Event poster preview" />`;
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
        el.operationsEventsBody.innerHTML = rows
          .slice(0, 20)
          .map((row) => {
            const rowStatus = normalizeOperationsEventStatus(row?.status);
            const deskEligible = rowStatus === "PUBLISHED" && String(row?.endsAt || row?.startsAt || "") >= todayIso;
            const shareEligible = rowStatus === "PUBLISHED" && !!buildOperationsPublicEventRegistrationUrl(row);
            return `
              <tr>
                <td>${escapeHtml(row?.title || "Event")}<div class="table-note">${escapeHtml(
                  row?.campusName || row?.campusCode || "Main / Unassigned"
                )}</div></td>
                <td>${escapeHtml(formatDate(row?.startsAt || row?.createdAt))}</td>
                <td><span class="badge ${workspaceBadgeClass(rowStatus)}">${escapeHtml(rowStatus)}</span></td>
                <td>${escapeHtml(formatCount(row?.ticketsSoldCount || 0))} sold<div class="table-note">${escapeHtml(
                  `${formatCount(row?.totalRegistrationCount || row?.totalRegistrationsCount || 0)} registrations | ${formatCount(
                    row?.externalRegistrationsCount || 0
                  )} external | target ${formatOperationsEventTarget(row?.capacity)}`
                )}</div></td>
                <td>${escapeHtml(row?.venue || "-")}</td>
                <td class="member-actions-cell">
                  <div class="actions-cell">
                    <button class="btn ghost" type="button" data-event-action="edit" data-id="${escapeHtml(String(row?.id || ""))}">Edit</button>
                    ${
                      shareEligible
                        ? `<button class="btn ghost" type="button" data-event-action="share" data-id="${escapeHtml(String(row?.id || ""))}">Share link</button>`
                        : ""
                    }
                    ${
                      deskEligible
                        ? `<button class="btn ghost" type="button" data-event-action="desk" data-id="${escapeHtml(String(row?.id || ""))}">Open event desk</button>`
                        : ""
                    }
                  </div>
                </td>
              </tr>
            `;
          })
          .join("");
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
    const totalAudience = broadcasts.reduce((sum, row) => sum + Number(row?.audienceCount || 0), 0);
    const totalSent = broadcasts.reduce((sum, row) => sum + Number(row?.sentCount || 0), 0);
    const totalFailed = broadcasts.reduce((sum, row) => sum + Number(row?.failedCount || 0), 0);

    if (el.operationsBroadcastsTotal) el.operationsBroadcastsTotal.textContent = formatCount(broadcasts.length);
    if (el.operationsBroadcastsAudience) el.operationsBroadcastsAudience.textContent = formatCount(totalAudience);
    if (el.operationsBroadcastsSent) el.operationsBroadcastsSent.textContent = formatCount(totalSent);
    if (el.operationsBroadcastsFailed) el.operationsBroadcastsFailed.textContent = formatCount(totalFailed);

    if (el.operationsBroadcastsMeta) {
      el.operationsBroadcastsMeta.textContent = broadcastsData?.unavailable
        ? broadcastsData?.error || "Broadcasts are unavailable right now."
        : isCommunicationsTab()
          ? `${formatCount(broadcasts.length)} recent broadcast(s), plus messaging audiences and templates.`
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
        el.operationsBroadcastsBody.innerHTML = broadcasts
          .slice(0, 12)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.title || "Broadcast")}</td>
              <td><span class="badge ${workspaceBadgeClass(row.status)}">${escapeHtml(String(row.status || "DRAFT"))}</span></td>
              <td>${escapeHtml(formatCount(row.audienceCount || 0))}</td>
              <td>${escapeHtml(formatDate(row.sentAt || row.createdAt))}</td>
            </tr>
          `)
          .join("");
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
        el.operationsBroadcastAudiencesBody.innerHTML = audiences
          .slice(0, 8)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.name || "Audience")}</td>
              <td>${escapeHtml(labelizeToken(row.segmentKey, "All members"))}${row.segmentTag ? `: ${escapeHtml(row.segmentTag)}` : ""}</td>
              <td><span class="badge ${row.active === false ? "failed" : "paid"}">${escapeHtml(row.active === false ? "Inactive" : "Active")}</span></td>
            </tr>
          `)
          .join("");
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
        el.operationsBroadcastTemplatesBody.innerHTML = templates
          .slice(0, 8)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.name || row.title || "Template")}</td>
              <td>${escapeHtml(labelizeToken(row.defaultSegmentKey, "All members"))}${row.defaultSegmentTag ? `: ${escapeHtml(row.defaultSegmentTag)}` : ""}</td>
              <td><span class="badge ${row.active === false ? "failed" : "paid"}">${escapeHtml(row.active === false ? "Inactive" : "Active")}</span></td>
            </tr>
          `)
          .join("");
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
        el.operationsVolunteersBody.innerHTML = overloadMembers
          .slice(0, 8)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.memberName || row.memberId || "Volunteer")}</td>
              <td>${escapeHtml(formatCount(row.activeRoles || 0))}</td>
              <td><span class="badge ${Number(row.activeRoles || 0) >= 4 ? "failed" : "pending"}">${escapeHtml(
                Number(row.activeRoles || 0) >= 4 ? "Overload" : "High load"
              )}</span></td>
            </tr>
          `)
          .join("");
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
        el.operationsVolunteerScheduleBody.innerHTML = todayRows
          .slice(0, 8)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.title || row.ministryName || "Schedule")}</td>
              <td>${escapeHtml(formatCount(row.assignmentCount || 0))}</td>
              <td>${escapeHtml(formatCount(row.servedCount || 0))}</td>
              <td>${escapeHtml(formatCount(row.noShowCount || 0))}</td>
            </tr>
          `)
          .join("");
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
        el.operationsVolunteerMinistriesBody.innerHTML = ministries
          .slice(0, 10)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.name || "Ministry")}</td>
              <td>${escapeHtml(row.campusName || "Main / Unassigned")}</td>
              <td>${escapeHtml(formatCount(row.roleCount || 0))}</td>
              <td>${escapeHtml(formatCount(row.activeVolunteerCount || 0))}</td>
            </tr>
          `)
          .join("");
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
        el.operationsVolunteerRolesBody.innerHTML = roles
          .slice(0, 10)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.roleName || "Role")}</td>
              <td>${escapeHtml(row.ministryName || "Ministry")}</td>
              <td>${escapeHtml(`${formatCount(row.defaultTermMonths || 0)} mo`)}</td>
              <td>${escapeHtml(formatCount(row.activeTermsCount || 0))}</td>
            </tr>
          `)
          .join("");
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
        el.operationsVolunteerReviewsBody.innerHTML = reviews
          .slice(0, 10)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.memberName || row.memberId || "Volunteer")}</td>
              <td>${escapeHtml(row.ministryRoleName || row.ministryName || "Role")}</td>
              <td>${escapeHtml(formatDateOnly(row.endDate))}</td>
              <td><span class="badge ${workspaceBadgeClass(row.status)}">${escapeHtml(String(row.status || "ACTIVE"))}</span></td>
            </tr>
          `)
          .join("");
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
        el.operationsVolunteerAuditBody.innerHTML = auditLogs
          .slice(0, 10)
          .map((row) => `
            <tr>
              <td>${escapeHtml(formatDate(row.createdAt))}</td>
              <td>${escapeHtml(labelizeToken(row.action, "Action"))}</td>
              <td>${escapeHtml(row.actorName || row.actorMemberRef || "System")}</td>
            </tr>
          `)
          .join("");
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
        el.operationsSchedulesBody.innerHTML = schedules
          .slice(0, 12)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.title || "Schedule")}</td>
              <td>${escapeHtml(formatDateOnly(row.scheduleDate))}</td>
              <td>${escapeHtml(row.ministryName || row.serviceName || "Ministry")}</td>
              <td><span class="badge ${workspaceBadgeClass(row.status)}">${escapeHtml(String(row.status || "DRAFT"))}</span></td>
              <td>${escapeHtml(formatCount(row.assignmentCount || 0))}</td>
            </tr>
          `)
          .join("");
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

    if (el.operationsGroupsTotal) el.operationsGroupsTotal.textContent = formatCount(groups.length);
    if (el.operationsGroupsActive) el.operationsGroupsActive.textContent = formatCount(activeGroups.length);
    if (el.operationsGroupsMembers) el.operationsGroupsMembers.textContent = formatCount(totalMembers);
    if (el.operationsGroupsMeetings) el.operationsGroupsMeetings.textContent = formatCount(meetings.length);

    if (el.operationsGroupsMeta) {
      const parts = [];
      if (groupsData?.unavailable) parts.push(groupsData?.error || "Groups are unavailable right now.");
      else parts.push(`${formatCount(groups.length)} group(s) loaded.`);
      if (selectedGroup?.name) parts.push(`Selected: ${selectedGroup.name}.`);
      el.operationsGroupsMeta.textContent = parts.join(" ");
    }

    if (el.operationsGroupsBody) {
      if (!groups.length) {
        renderEmpty(
          el.operationsGroupsBody,
          5,
          groupsData?.unavailable ? groupsData?.error || "Groups are unavailable." : "No groups created yet."
        );
      } else {
        el.operationsGroupsBody.innerHTML = groups
          .slice(0, 12)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.name || "Group")}</td>
              <td>${escapeHtml(row.leaderName || "Unassigned")}</td>
              <td>${escapeHtml(labelizeToken(row.groupType, "Group"))}</td>
              <td>${escapeHtml(formatCount(row.memberCount || 0))}</td>
              <td class="member-actions-cell">
                <div class="actions-cell">
                  <button class="btn ghost" type="button" data-group-action="open" data-id="${escapeHtml(row.id)}">Open</button>
                  <button class="btn ghost" type="button" data-group-action="toggle" data-id="${escapeHtml(row.id)}">${
                    row.active === false ? "Restore" : "Pause"
                  }</button>
                </div>
              </td>
            </tr>
          `)
          .join("");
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
        el.operationsGroupMembersBody.innerHTML = members
          .slice(0, 12)
          .map((row) => `
            <tr>
              <td>${escapeHtml(row.fullName || row.memberId || "Member")}</td>
              <td>${escapeHtml(labelizeToken(row.role, "Member"))}</td>
              <td>${escapeHtml(formatContactLine(row.phone, row.email) || "-")}</td>
              <td>${escapeHtml(formatDateOnly(row.joinedOn || row.createdAt))}</td>
            </tr>
          `)
          .join("");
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
        el.operationsGroupMeetingsBody.innerHTML = meetings
          .slice(0, 12)
          .map((row) => `
            <tr>
              <td>${escapeHtml(formatDateOnly(row.meetingDate))}</td>
              <td>${escapeHtml(row.location || selectedGroup?.defaultLocation || "-")}</td>
              <td><span class="badge ${workspaceBadgeClass(row.status)}">${escapeHtml(String(row.status || "SCHEDULED"))}</span></td>
              <td>${escapeHtml(formatCount(row.attendanceCount || row.presentCount || 0))}</td>
            </tr>
          `)
          .join("");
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
        el.operationsChildrenBody.innerHTML = filteredChildren
          .map((row) => {
            const rowKey = operationsChildRowKey(row);
            const canEdit = String(row?.source || "").toUpperCase() === "HOUSEHOLD" || isEditableWalkInChildRow(row);
            return `
              <tr>
                <td>${escapeHtml(row.childName || row.childMemberName || "Child")}</td>
                <td>${escapeHtml(row.parentMemberName || row.parentName || "-")}</td>
                <td>${escapeHtml(labelizeToken(row.source, "Unknown"))}</td>
                <td>${escapeHtml(formatDate(row.lastSeenAt || row.updatedAt || row.createdAt))}</td>
                <td class="member-actions-cell">
                  <div class="actions-cell">
                    <button
                      class="btn ghost"
                      type="button"
                      data-child-profile-action="checkin"
                      data-id="${escapeHtml(rowKey)}"
                    >Check in</button>
                    ${
                      canEdit
                        ? `
                          <button
                            class="btn ghost"
                            type="button"
                            data-child-profile-action="edit"
                            data-id="${escapeHtml(rowKey)}"
                          >Edit</button>
                        `
                        : `<span class="table-note">Use Add child profile to save this child.</span>`
                    }
                  </div>
                </td>
              </tr>
            `;
          })
          .join("");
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
        el.operationsChildrenCheckinsBody.innerHTML = checkIns
          .map((row) => {
            const status = String(row?.status || "").trim().toUpperCase() || "CHECKED_IN";
            const lastMovement = row?.checkedOutAt || row?.checkedInAt || row?.createdAt || null;
            return `
              <tr>
                <td>${escapeHtml(row.childName || row.childMemberName || "Child")}</td>
                <td>${escapeHtml(row.parentName || row.parentMemberName || "-")}</td>
                <td><span class="badge ${workspaceBadgeClass(status)}">${escapeHtml(labelizeToken(status, "Checked in"))}</span></td>
                <td>${escapeHtml(formatDate(lastMovement))}</td>
                <td class="member-actions-cell">
                  <div class="actions-cell">
                    ${
                      status === "CHECKED_OUT"
                        ? `<span class="table-note">Checked out</span>`
                        : `<button class="btn ghost" type="button" data-child-checkin-action="pickup" data-id="${escapeHtml(row.id)}">Pickup</button>`
                    }
                  </div>
                </td>
              </tr>
            `;
          })
          .join("");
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
      button.setAttribute("aria-pressed", active ? "true" : "false");
    });
    $$("[data-checkin-door-mode]").forEach((button) => {
      const mode = normalizeCheckInDoorMode(button.getAttribute("data-checkin-door-mode"));
      const active = mode === normalizeCheckInDoorMode(state.operationsDesk?.doorMode);
      button.classList.toggle("is-active", active);
      button.setAttribute("aria-pressed", active ? "true" : "false");
    });
    $$("[data-checkin-kids-action]").forEach((button) => {
      const actionName = normalizeCheckInKidsAction(button.getAttribute("data-checkin-kids-action"));
      const active = actionName === normalizeCheckInKidsAction(state.operationsDesk?.kidsAction);
      button.classList.toggle("is-active", active);
      button.setAttribute("aria-pressed", active ? "true" : "false");
    });
  }

  function renderOperationsDeskServiceSelect() {
    if (!el.operationsDeskServiceSelect) return;
    const rows = (Array.isArray(state.operationsServiceRows) ? state.operationsServiceRows : []).filter(
      (row) => !isConnectGroupServiceRow(row)
    );

    if (!rows.length) {
      el.operationsDeskServiceSelect.innerHTML = `<option value="">No services available</option>`;
      el.operationsDeskServiceSelect.disabled = true;
      state.operationsDesk.serviceId = "";
      return;
    }

    let selectedId = String(state.operationsDesk?.serviceId || "").trim();
    if (!rows.some((row) => String(row?.id || "") === selectedId)) {
      selectedId = String(rows[0]?.id || "").trim();
      state.operationsDesk.serviceId = selectedId;
    }

    el.operationsDeskServiceSelect.disabled = false;
    el.operationsDeskServiceSelect.innerHTML = rows
      .map((row) => {
        const label = operationsDeskServiceLabel(row);
        return `<option value="${escapeHtml(row?.id || "")}">${escapeHtml(label)}</option>`;
      })
      .join("");
    el.operationsDeskServiceSelect.value = selectedId;
  }

  function renderOperationsDeskEventSelect() {
    if (!el.operationsDeskEventSelect) return;
    if (state.operationsDesk.eventsLoading) {
      el.operationsDeskEventSelect.innerHTML = `<option value="">Loading events...</option>`;
      el.operationsDeskEventSelect.disabled = true;
      return;
    }

    const rows = Array.isArray(state.operationsDesk?.eventRows) ? state.operationsDesk.eventRows : [];
    if (!rows.length) {
      const label = state.operationsDesk.eventsUnavailable
        ? state.operationsDesk.eventsError || "Events unavailable"
        : "No published events found";
      el.operationsDeskEventSelect.innerHTML = `<option value="">${escapeHtml(label)}</option>`;
      el.operationsDeskEventSelect.disabled = true;
      state.operationsDesk.eventId = "";
      return;
    }

    let selectedId = String(state.operationsDesk?.eventId || "").trim();
    if (!rows.some((row) => String(row?.id || "") === selectedId)) {
      selectedId = String(rows[0]?.id || "").trim();
      state.operationsDesk.eventId = selectedId;
    }

    el.operationsDeskEventSelect.disabled = false;
    el.operationsDeskEventSelect.innerHTML = rows
      .map((row) => `<option value="${escapeHtml(row?.id || "")}">${escapeHtml(operationsDeskEventLabel(row))}</option>`)
      .join("");
    el.operationsDeskEventSelect.value = selectedId;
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
      el.operationsDeskKidsChildSelect.innerHTML = `<option value="">Loading children...</option>`;
      el.operationsDeskKidsChildSelect.disabled = true;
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
      el.operationsDeskKidsChildSelect.innerHTML = `<option value="">No saved child selected</option>`;
      el.operationsDeskKidsChildSelect.disabled = false;
      state.operationsDesk.kidsSelectedChildKey = "";
      return;
    }

    let selectedKey = String(state.operationsDesk?.kidsSelectedChildKey || "").trim();
    if (!rows.some((row) => String(row?.selectionKey || row?.id || "").trim() === selectedKey)) {
      selectedKey = "";
      state.operationsDesk.kidsSelectedChildKey = "";
    }

    el.operationsDeskKidsChildSelect.disabled = false;
    el.operationsDeskKidsChildSelect.innerHTML =
      `<option value="">Use walk-in fields instead</option>` +
      rows
        .map((row) => {
          const rowKey = String(row?.selectionKey || row?.id || "").trim();
          return `<option value="${escapeHtml(rowKey)}">${escapeHtml(operationsDeskChildLabel(row))}</option>`;
        })
        .join("");
    el.operationsDeskKidsChildSelect.value = selectedKey;
  }

  function renderOperationsDeskKidsPickupOptions() {
    if (!el.operationsDeskKidsPickupSelect) return;
    if (state.operationsDesk.kidsCheckInsLoading) {
      el.operationsDeskKidsPickupSelect.innerHTML = `<option value="">Loading open check-ins...</option>`;
      el.operationsDeskKidsPickupSelect.disabled = true;
      return;
    }

    const rows = Array.isArray(state.operationsDesk?.kidsCheckIns) ? state.operationsDesk.kidsCheckIns : [];
    if (!rows.length) {
      const label = state.operationsDesk.kidsCheckInsUnavailable
        ? state.operationsDesk.kidsCheckInsError || "Children check-ins unavailable"
        : "No open child check-ins for this service";
      el.operationsDeskKidsPickupSelect.innerHTML = `<option value="">${escapeHtml(label)}</option>`;
      el.operationsDeskKidsPickupSelect.disabled = true;
      state.operationsDesk.kidsSelectedCheckInId = "";
      return;
    }

    let selectedId = String(state.operationsDesk?.kidsSelectedCheckInId || "").trim();
    if (!rows.some((row) => String(row?.id || "").trim() === selectedId)) {
      selectedId = String(rows[0]?.id || "").trim();
      state.operationsDesk.kidsSelectedCheckInId = selectedId;
    }

    el.operationsDeskKidsPickupSelect.disabled = false;
    el.operationsDeskKidsPickupSelect.innerHTML = rows
      .map((row) => `<option value="${escapeHtml(row?.id || "")}">${escapeHtml(operationsDeskChildCheckInLabel(row))}</option>`)
      .join("");
    el.operationsDeskKidsPickupSelect.value = selectedId;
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

    el.operationsDeskResult.className = `operations-desk-result operations-desk-result-${escapeHtml(tone)}`;
    el.operationsDeskResult.innerHTML = `
      <div class="operations-desk-result-kicker">${escapeHtml(labelizeToken(tone, "Info"))}</div>
      <h4>${escapeHtml(title)}</h4>
      ${message ? `<p>${escapeHtml(message)}</p>` : ""}
      ${context ? `<p class="meta-line">${escapeHtml(context)}</p>` : ""}
      ${
        pills.length
          ? `<div class="operations-desk-result-pills">${pills
              .map((pill) => `<span class="badge ${escapeHtml(String(pill.tone || "info"))}">${escapeHtml(String(pill.label || ""))}</span>`)
              .join("")}</div>`
          : ""
      }
    `;
  }

  function renderOperationsDeskLiveAttendance() {
    if (!el.operationsDeskLiveBody || !el.operationsDeskLiveSummary || !el.operationsDeskLiveMeta) return;
    if (state.operationsDesk.liveLoading) {
      el.operationsDeskLiveMeta.textContent = "Loading live attendance...";
      el.operationsDeskLiveSummary.innerHTML = "";
      renderSkeletonRows(el.operationsDeskLiveBody, 3, 4);
      return;
    }

    const data = state.operationsDesk.liveData || {};
    const service = data?.service || currentOperationsDeskServiceRow() || null;
    const rows = Array.isArray(data?.rows) ? data.rows : [];
    const summary = data?.summary || {};

    if (data?.unavailable) {
      el.operationsDeskLiveMeta.textContent = data?.error || "Live attendance is unavailable right now.";
      el.operationsDeskLiveSummary.innerHTML = "";
      renderEmpty(el.operationsDeskLiveBody, 3, data?.error || "Live attendance is unavailable.");
      return;
    }

    if (!service?.id) {
      el.operationsDeskLiveMeta.textContent = "Select a service to load live attendance context.";
      el.operationsDeskLiveSummary.innerHTML = "";
      renderEmpty(el.operationsDeskLiveBody, 3, "No service selected yet.");
      return;
    }

    el.operationsDeskLiveMeta.textContent = `${operationsDeskServiceLabel(service)}.`;
    el.operationsDeskLiveSummary.innerHTML = `
      <article class="stat-card"><p>Total</p><h3>${escapeHtml(formatCount(summary?.total || 0))}</h3></article>
      <article class="stat-card"><p>Children</p><h3>${escapeHtml(formatCount(summary?.childrenCheckIns || 0))}</h3></article>
      <article class="stat-card"><p>Usher desk</p><h3>${escapeHtml(formatCount(summary?.usherCount || 0))}</h3></article>
      <article class="stat-card"><p>Last update</p><h3>${escapeHtml(summary?.lastCheckInAt ? formatDate(summary.lastCheckInAt) : "-")}</h3></article>
    `;

    if (!rows.length) {
      renderEmpty(el.operationsDeskLiveBody, 3, "No live check-ins for this service yet.");
      return;
    }

    el.operationsDeskLiveBody.innerHTML = rows
      .slice(0, CHECKIN_DESK_LIVE_LIMIT)
      .map(
        (row) => `
          <tr>
            <td>${escapeHtml(row?.memberName || row?.memberId || "Member")}</td>
            <td>${escapeHtml(labelizeToken(row?.method || "USHER"))}</td>
            <td>${escapeHtml(formatDate(row?.checkedInAt || row?.createdAt))}</td>
          </tr>
        `
      )
      .join("");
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
      setOperationsDeskResult({
        tone: "success",
        title: data?.existing ? "Member profile refreshed" : "Member registered",
        message: `${String(member?.fullName || fullName).trim() || "Member"} is ready for Church Life and app activation.`,
        context: memberRef ? "Door desk was prefilled with this member reference for the selected service." : "",
        pills: data?.existing ? [{ tone: "active", label: "Existing member" }] : [{ tone: "success", label: "New member" }],
      });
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
      renderSkeletonRows(el.operationsTrendBody, 2, 6);
      renderSkeletonRows(el.operationsQueueBody, 3, 6);

      const [overviewData, followupsData, attendanceData, servicesData] = await Promise.all([
        safeWorkspaceRequest(() => apiRequest("/api/admin/operations/overview"), {
          attention: {},
          snapshot: {},
          trend: { weeks: [], retention4w: 0 },
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/followups" + buildQuery({ limit: 8 })), {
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
      ]);

      renderOperationsOverview(overviewData, followupsData, attendanceData, servicesData);
      return;
    }

    if (currentView === "attendance") {
      if (el.operationsAttendanceMeta) el.operationsAttendanceMeta.textContent = "Loading attendance tracker...";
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

      const insightsData = await safeWorkspaceRequest(
        () => apiRequest("/api/admin/operations/insights" + buildQuery({ weeks: 8, serviceLimit: 20 })),
        { overview: {}, weeklyTrend: [], atRiskMembers: [] }
      );
      renderOperationsInsights(insightsData);
      return;
    }

    if (currentView === "services") {
      if (el.operationsServicesMeta) el.operationsServicesMeta.textContent = "Loading services...";
      renderSkeletonRows(el.operationsServicesBody, 4, 7);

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
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/followups" + buildQuery({ limit: 40 })), {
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
      renderOperationsFollowups(followupsData, autoPreviewData);
      return;
    }

    if (currentView === "groups") {
      if (el.operationsGroupsMeta) {
        el.operationsGroupsMeta.textContent = "Loading groups...";
      }
      renderSkeletonRows(el.operationsGroupsBody, 5, 6);
      renderSkeletonRows(el.operationsGroupMembersBody, 4, 6);
      renderSkeletonRows(el.operationsGroupMeetingsBody, 4, 6);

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

    await apiRequest("/api/admin/church-life/followups", {
      method: "POST",
      body: {
        title: String(title || "").trim(),
        followupType: "CARE",
        memberRef: String(memberRef || "").trim() || null,
        visitorName: visitorName || null,
        dueAt: dueAt || null,
      },
    });
    toast("Follow-up created.", "success");
    await loadOperationsWorkspace({ view: "followups" });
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

  async function sendBroadcastFromPrompt() {
    const title = await promptAction({
      title: "Send broadcast",
      body: "This sends a simple in-app broadcast to all members.",
      label: "Title",
      placeholder: "Weekend service reminder",
      okLabel: "Next",
    });
    if (title === null) return;
    const body = await promptAction({
      title: "Broadcast body",
      body: "Keep it short and direct.",
      label: "Message",
      placeholder: "See you at service this Sunday at 09:00.",
      okLabel: "Send broadcast",
    });
    if (body === null) return;
    if (!String(title || "").trim() || !String(body || "").trim()) {
      toast("Broadcast title and message are required.", "error");
      return;
    }

    await apiRequest("/api/admin/church-life/broadcasts", {
      method: "POST",
      body: {
        title: String(title || "").trim(),
        body: String(body || "").trim(),
        segmentKey: "ALL_MEMBERS",
      },
    });
    toast("Broadcast sent.", "success");
    await loadOperationsWorkspace({ view: "broadcasts" });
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
    el.operationsChildrenParentSummary.innerHTML = `
      <strong>${escapeHtml(parent.fullName || "Parent found")}</strong>
      <span>${escapeHtml(summaryParts.join(" | ") || "Saved member profile found in this church.")}</span>
    `;
  }

  function renderOperationsChildrenEditorContext() {
    if (!el.operationsChildrenEditorContext) return;
    const mode = normalizeOperationsChildrenEditorMode(state.operationsChildrenEditor?.mode);
    const row = currentOperationsChildrenEditorRow();
    if (mode === "idle") {
      el.operationsChildrenEditorContext.innerHTML = `<div class="empty-state">Choose Add child profile or Edit to open the child form.</div>`;
      return;
    }

    if (mode === "create-household") {
      const parent = state.operationsChildrenEditor?.parent || null;
      el.operationsChildrenEditorContext.innerHTML = `
        <div class="operations-children-context-card">
          <p class="meta-line">Household profile</p>
          <h3>Create a saved child profile</h3>
          <p>${escapeHtml(
            parent?.memberPk
              ? `This child will be saved under ${parent.fullName || "the selected parent"} and available in future children desk flows.`
              : "Start by finding the parent already saved in ChurPay, then complete the child profile details below."
          )}</p>
        </div>
      `;
      return;
    }

    if (mode === "edit-walkin") {
      const contactLine = formatContactLine(row?.parentPhone, row?.parentEmail);
      el.operationsChildrenEditorContext.innerHTML = `
        <div class="operations-children-context-card">
          <p class="meta-line">Walk-in cleanup</p>
          <h3>${escapeHtml(row?.childName || row?.childMemberName || "Walk-in child")}</h3>
          <p>${escapeHtml(
            contactLine
              ? `Update the walk-in record for ${row?.parentName || row?.parentMemberName || "this family"} so later check-ins stay clean.`
              : "Tidy the returning walk-in record so future children check-ins use clearer family context."
          )}</p>
          <div class="operations-children-context-meta">
            <span>${escapeHtml(labelizeToken(row?.source, "Walk in"))}</span>
            <span>${escapeHtml(row?.lastSeenAt ? `Last seen ${formatDate(row.lastSeenAt)}` : "Editable walk-in record")}</span>
          </div>
        </div>
      `;
      return;
    }

    el.operationsChildrenEditorContext.innerHTML = `
      <div class="operations-children-context-card">
        <p class="meta-line">Saved household profile</p>
        <h3>${escapeHtml(row?.childName || row?.childMemberName || "Child profile")}</h3>
        <p>${escapeHtml(
          row?.parentMemberName || row?.parentName
            ? `Update the saved child profile linked to ${row.parentMemberName || row.parentName}.`
            : "Update the saved household child profile details below."
        )}</p>
        <div class="operations-children-context-meta">
          <span>${escapeHtml(labelizeToken(row?.source, "Household"))}</span>
          <span>${escapeHtml(row?.lastSeenAt ? `Last seen ${formatDate(row.lastSeenAt)}` : "Saved child profile")}</span>
        </div>
      </div>
    `;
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
      if (!name) throw new Error("Church name is required");

      const body = { name };
      if (joinCode) body.joinCode = joinCode;

      if (state.church) {
        await apiRequest("/api/auth/church/me", { method: "PATCH", body });
      } else {
        await apiRequest("/api/auth/church/me", { method: "POST", body });
      }

      await Promise.all([loadChurch(), loadProfile()]);
      toast("Church profile saved.", "success");
    } catch (err) {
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
      if (password) payload.password = password;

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
      await loadProfile();
      toast("Profile updated.", "success");
    } catch (err) {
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
    await Promise.all([loadProfile(), loadChurch(), loadFunds()]);
    await loadPortalSettings();
  }

  async function onLoginSubmit(event) {
    event.preventDefault();
    showAuthError("");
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
    if (el.twoFactorBackBtn) {
      el.twoFactorBackBtn.addEventListener("click", () => {
        setAuthStep(null);
        showAuthError("");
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

    el.themeToggleBtn.addEventListener("click", () => {
      const preference = currentThemePreference();
      if (preference === "system") {
        const next = currentTheme() === "dark" ? "light" : "dark";
        applyTheme(next);
        return;
      }
      applyTheme("system");
    });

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

    if (el.financeRecurringForm) {
      el.financeRecurringForm.addEventListener("submit", async (event) => {
        try {
          await submitFinanceRecurring(event);
        } catch (err) {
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
        if (target.closest("select, button, a, input, label")) return;
        const row = target.closest("tr[data-member-id]");
        if (!row) return;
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
          setBusy(el.refreshOperationsBtn, true, "Refreshing...", "Refresh Church Life");
          await loadOperationsWorkspace();
        } catch (err) {
          toast(err.message || "Could not refresh Church Life", "error");
        } finally {
          setBusy(el.refreshOperationsBtn, false, "Refreshing...", "Refresh Church Life");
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

    if (el.createFollowupBtn) {
      el.createFollowupBtn.addEventListener("click", () => {
        createFollowupFromPrompt().catch((err) => toast(err?.message || "Could not create follow-up.", "error"));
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
        state.operationsFollowupSelectedId = String(row.getAttribute("data-followup-id") || "").trim();
        updateOperationsFollowupRowSelection();
        void syncOperationsFollowupDetail();
      });
      el.operationsFollowupsBody.addEventListener("keydown", (event) => {
        const target = event.target;
        if (!(target instanceof Element)) return;
        const row = target.closest("tr[data-followup-id]");
        if (!row) return;
        if (event.key !== "Enter" && event.key !== " ") return;
        event.preventDefault();
        state.operationsFollowupSelectedId = String(row.getAttribute("data-followup-id") || "").trim();
        updateOperationsFollowupRowSelection();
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
        const nextRow = state.operationsFollowupRows.find((item) => followupMemberKey(item) === memberKey);
        if (!nextRow) return;
        state.operationsFollowupSelectedId = String(nextRow.id || "").trim();
        updateOperationsFollowupRowSelection();
        updateOperationsFollowupMemberSelection();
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
        const nextRow = state.operationsFollowupRows.find((item) => followupMemberKey(item) === memberKey);
        if (!nextRow) return;
        state.operationsFollowupSelectedId = String(nextRow.id || "").trim();
        updateOperationsFollowupRowSelection();
        updateOperationsFollowupMemberSelection();
        void syncOperationsFollowupDetail();
      });
    }

    if (el.operationsFollowupOpenPeopleBtn) {
      el.operationsFollowupOpenPeopleBtn.addEventListener("click", () => {
        openSelectedFollowupInPeople().catch((err) => toast(err?.message || "Could not open People.", "error"));
      });
    }

    if (el.sendBroadcastBtn) {
      el.sendBroadcastBtn.addEventListener("click", () => {
        sendBroadcastFromPrompt().catch((err) => toast(err?.message || "Could not send broadcast.", "error"));
      });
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
        void openOperationsCheckInDesk({
          mode: "kids",
          kidsAction: "checkin",
          serviceId: state.operationsChildrenService?.id || state.operationsDesk.serviceId || "",
          source: "WALK_IN",
        }).catch((err) => toast(err?.message || "Could not open kids desk.", "error"));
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
        const actionEl = origin.closest("button[data-group-action][data-id]");
        if (!actionEl) return;
        const groupId = actionEl.getAttribute("data-id");
        const action = actionEl.getAttribute("data-group-action");
        if (!groupId || !action) return;
        if (action === "open") {
          state.operationsGroupId = groupId;
          void loadOperationsWorkspace({ view: "groups" });
          return;
        }
        if (action === "toggle") {
          void toggleGroupActive(groupId).catch((err) => toast(err?.message || "Could not update group.", "error"));
        }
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

    const preferredTheme = window.localStorage.getItem(THEME_KEY) || "system";
    applyTheme(preferredTheme);
    startSystemThemeSync();

    showLoading(true);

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
