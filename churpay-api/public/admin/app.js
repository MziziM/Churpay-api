(function () {
  "use strict";

  const TOKEN_KEY = "churpay.admin.token";
  const THEME_KEY = "churpay.admin.theme.vessel";
  const LAST_ACTIVITY_KEY = "churpay.admin.lastActivityAt";
  const INACTIVITY_TIMEOUT_MS = 30 * 60 * 1000;
  const INACTIVITY_WARNING_BEFORE_MS = 60 * 1000;
  const ACTIVITY_EVENTS = ["pointerdown", "click", "keydown", "touchstart", "input", "wheel"];
  const SYSTEM_THEME_QUERY = "(prefers-color-scheme: dark)";
  const STATEMENT_IMPORT_RULES_KEY = "churpay.admin.statementImportRules.v1";
  const STATEMENT_EXPENSE_CATEGORY_OPTIONS = [
    "Bank fees",
    "Utilities",
    "Rent",
    "Payroll",
    "Refunds",
    "Subscriptions",
    "Supplies",
    "Transport",
    "Fuel",
    "Airtime",
    "Repairs",
    "Other expense",
  ];
  const STATEMENT_INCOME_CATEGORY_OPTIONS = [
    "Other income",
    "Bank deposit",
    "Grant",
    "Rental income",
    "Refund received",
    "Interest",
    "Project income",
    "Sponsorship",
    "Transfers",
  ];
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
    projects: [],
    projectEditingId: "",
    jobs: [],
    jobApplications: [],
    jobEditingId: "",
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
    financeView: "overview",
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
    pendingExpenseReceiptId: "",
    financeCashRows: [],
    financeCashMeta: { count: 0, returned: 0, limit: 20, offset: 0 },
    financeCashDepositRows: [],
    financeCashDepositMeta: { count: 0, returned: 0, limit: 12, offset: 0 },
    financeAnnualRows: [],
    financeAnnualSummary: { income: 0, expenses: 0, net: 0, incomeCount: 0, expenseCount: 0 },
    financeExpenseAuditRows: [],
    financeExpenseAuditMeta: { count: 0, returned: 0, limit: 20, offset: 0 },
    financeBudgetMonth: "",
    financeBudgetRows: [],
    financeBudgetSummary: { totalBudget: 0, totalActual: 0, remaining: 0 },
    financeRecurringRows: [],
    financeRecurringMeta: { count: 0, returned: 0, limit: 12, offset: 0 },
    financeRecurringResult: null,
    financePledgeRows: [],
    financePledgeMeta: { count: 0, returned: 0, limit: 20, offset: 0 },
    financePledgeSummary: { active: 0, pledged: 0, received: 0, remaining: 0 },
    financeSection18aRows: [],
    financeSection18aData: null,
    financeSection18aTaxYear: new Date().getMonth() + 1 >= 3 ? new Date().getFullYear() + 1 : new Date().getFullYear(),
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
    paystackStatus: null,
    section18aSettings: null,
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
    operationsEventFilters: {
      search: "",
      status: "",
      ticketMode: "",
    },
    operationsBroadcastRows: [],
    operationsBroadcastAudienceRows: [],
    operationsBroadcastTemplateRows: [],
    communicationsMessagingUsage: null,
    operationsChildrenRows: [],
    operationsChildrenCheckInRows: [],
    operationsChildrenService: null,
    operationsChildrenFilters: {
      search: "",
      source: "ALL",
    },
    payroll: {
      employees: [],
      runs: [],
      summary: {},
      selectedRun: null,
      memberOptions: [],
      editingEmployeeId: "",
    },
    volunteers: {
      ministries: [],
      ministryRoles: [],
      members: [],
      terms: [],
      teams: [],
      month: "",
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
    payouts: "/admin/finance/payouts",
    budget: "/admin/finance/budget",
    payroll: "/admin/payroll",
    projects: "/admin/projects",
    jobs: "/admin/jobs",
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
    payouts: "Payouts",
    budget: "Budget",
    payroll: "Payroll",
    projects: "Projects",
    jobs: "Church Jobs",
    qr: "QR Codes",
    members: "People",
    operations: "Church Life",
    communications: "Comms",
    settings: "Setup",
  };
  const ENABLE_VOLUNTEERS_TIER = true;
  const ENABLE_GROUPS_TIER = false;

  const CHURCH_LIFE_VIEWS = [
    "overview",
    "attendance",
    "insights",
    "services",
    "followups",
    "prayer",
    "events",
    "broadcasts",
    "children",
  ];
  if (ENABLE_GROUPS_TIER) CHURCH_LIFE_VIEWS.push("groups");
  if (ENABLE_VOLUNTEERS_TIER) CHURCH_LIFE_VIEWS.push("volunteers");
  const CHURCH_LIFE_VIEW_ALIASES = {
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
    events: "Events",
    ...(ENABLE_VOLUNTEERS_TIER ? { volunteers: "Volunteers" } : {}),
    children: "Children",
  };
  const MESSAGE_TEMPLATE_OPTIONS = [
    "service_reminder",
    "event_invite",
    "visitor_welcome",
    "giving_receipt",
    "prayer_reply",
    "checkin_confirm",
    "pickup_code",
    "otp_code",
  ];
  const CHURCH_LIFE_VIEW_PANELS = {
    overview: ["operationsViewOverview"],
    attendance: ["operationsViewAttendance"],
    insights: ["operationsViewInsights"],
    services: ["operationsViewServices"],
    followups: ["operationsViewFollowups"],
    ...(ENABLE_GROUPS_TIER ? { groups: ["operationsViewGroups"] } : {}),
    prayer: ["operationsViewPrayer"],
    events: ["operationsViewEvents"],
    ...(ENABLE_VOLUNTEERS_TIER ? { volunteers: ["operationsViewVolunteers"] } : {}),
    children: ["operationsViewChildren"],
  };
  const FINANCE_VIEWS = ["overview", "donors", "cash", "expenses", "reports"];
  const FINANCE_VIEW_PANELS = {
    overview: ["financeViewOverview"],
    donors: ["financeViewDonors", "financeViewPlans"],
    cash: ["financeViewCash"],
    expenses: ["financeViewExpenses"],
    reports: ["financeViewReports"],
  };
  const ADVANCED_FINANCE_VIEWS = new Set(["cash", "expenses", "reports"]);
  const ADVANCED_FINANCE_TABS = new Set(["budget"]);
  const ADVANCED_FINANCE_TIER_CODES = new Set(["GROWTH", "CHURCH_PLUS", "ENTERPRISE"]);
  const CHURCH_PLUS_FINANCE_TIER_CODES = new Set(["CHURCH_PLUS", "ENTERPRISE"]);
  const CHECKIN_DESK_MODES = ["door", "registration", "event", "kids"];
  const CHECKIN_DOOR_MODES = ["member", "visitor"];
  const CHECKIN_KIDS_ACTIONS = ["checkin", "pickup"];
  const CHECKIN_DESK_LIVE_LIMIT = 10;
  const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
  const EVENT_POSTER_SOURCE_MAX_BYTES = 20 * 1024 * 1024;
  const EVENT_POSTER_DATA_URL_MAX_LENGTH = 850000;
  const PROJECT_IMAGE_SOURCE_MAX_BYTES = 20 * 1024 * 1024;
  const PROJECT_IMAGE_DATA_URL_MAX_LENGTH = 135000;
  const PROJECT_IMAGE_TOTAL_DATA_URL_MAX_LENGTH = 820000;

  const ADMIN_PORTAL_TABS = Object.keys(TAB_TITLE);
  const DEFAULT_ACCOUNTANT_TABS = ["dashboard", "transactions", "statements"];
  const ACCOUNTANT_TAB_LABELS = {
    dashboard: "Home",
    transactions: "Transactions",
    statements: "Statements",
    funds: "Funds",
    payouts: "Payouts",
    projects: "Projects",
    jobs: "Church Jobs",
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
    statementImportReviewDialog: $("statementImportReviewDialog"),
    statementImportReviewSummary: $("statementImportReviewSummary"),
    statementImportReviewBody: $("statementImportReviewBody"),
    statementImportReviewCancelBtn: $("statementImportReviewCancelBtn"),
    statementImportReviewConfirmBtn: $("statementImportReviewConfirmBtn"),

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
    financeGraphTrendCount: $("financeGraphTrendCount"),
    financeTodayAmount: $("financeTodayAmount"),
    refreshFinanceBtn: $("refreshFinanceBtn"),
    payoutsPanelMount: $("payoutsPanelMount"),
    financePayoutsSection: $("financePayoutsSection"),
    financeViewPayouts: $("financeViewPayouts"),
    refreshPayoutsBtn: $("refreshPayoutsBtn"),
    financePayoutsContent: $("financePayoutsContent"),
    financePayoutsDisconnected: $("financePayoutsDisconnected"),
    financePayoutsMeta: $("financePayoutsMeta"),
    adminPayoutStatusSelect: $("adminPayoutStatusSelect"),
    adminPayoutFromInput: $("adminPayoutFromInput"),
    adminPayoutToInput: $("adminPayoutToInput"),
    applyAdminPayoutFiltersBtn: $("applyAdminPayoutFiltersBtn"),
    financeNextPayoutAmount: $("financeNextPayoutAmount"),
    financeNextPayoutMeta: $("financeNextPayoutMeta"),
    financeLastPayoutAmount: $("financeLastPayoutAmount"),
    financeLastPayoutMeta: $("financeLastPayoutMeta"),
    financeMonthPayoutAmount: $("financeMonthPayoutAmount"),
    financeMonthPayoutMeta: $("financeMonthPayoutMeta"),
    financePayoutsEmpty: $("financePayoutsEmpty"),
    financePayoutsBody: $("financePayoutsBody"),
    connectPaystackBtn: $("connectPaystackBtn"),
    paystackSetupCard: $("paystackSetupCard"),
    paystackSetupMeta: $("paystackSetupMeta"),
    platformFeeTierMeta: $("platformFeeTierMeta"),
    platformTierFeaturesMeta: $("platformTierFeaturesMeta"),
    paystackSetupBadge: $("paystackSetupBadge"),
    paystackBankCodeInput: $("paystackBankCodeInput"),
    paystackAccountNumberInput: $("paystackAccountNumberInput"),
    paystackAccountNameText: $("paystackAccountNameText"),
    paystackPaymentMethodsText: $("paystackPaymentMethodsText"),
    verifyPaystackAccountBtn: $("verifyPaystackAccountBtn"),
    savePaystackSubaccountBtn: $("savePaystackSubaccountBtn"),
    disconnectPaystackBtn: $("disconnectPaystackBtn"),
    recordManualDonationBtn: $("recordManualDonationBtn"),
    recordOtherIncomeBtn: $("recordOtherIncomeBtn"),
    recordExpenseBtn: $("recordExpenseBtn"),
    recordPledgeBtn: $("recordPledgeBtn"),
    importStatementBtn: $("importStatementBtn"),
    statementImportFileInput: $("statementImportFileInput"),
    expenseReceiptFileInput: $("expenseReceiptFileInput"),
    financeTitle: $("financeTitle"),
    financeMeta: $("financeMeta"),
    financeThisMonthAmount: $("financeThisMonthAmount"),
    financePreviousMonthAmount: $("financePreviousMonthAmount"),
    financeAmountChange: $("financeAmountChange"),
    financeThisMonthDonors: $("financeThisMonthDonors"),
    financeDonorChange: $("financeDonorChange"),
    financeThisMonthTransactions: $("financeThisMonthTransactions"),
    financeTransactionChange: $("financeTransactionChange"),
    financeThisMonthExpenses: $("financeThisMonthExpenses"),
    financePreviousMonthExpenses: $("financePreviousMonthExpenses"),
    financeExpenseChange: $("financeExpenseChange"),
    financeThisMonthNet: $("financeThisMonthNet"),
    financeNetChange: $("financeNetChange"),
    financeRecurringGross: $("financeRecurringGross"),
    financeReconcileStrip: $("financeReconcileStrip"),
    financeAdvancedLockedCard: $("financeAdvancedLockedCard"),
    financeAdvancedLockedEyebrow: $("financeAdvancedLockedEyebrow"),
    financeAdvancedLockedTitle: $("financeAdvancedLockedTitle"),
    financeAdvancedLockedMessage: $("financeAdvancedLockedMessage"),
    financeAdvancedLockedFeatures: $("financeAdvancedLockedFeatures"),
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
    financeCashMeta: $("financeCashMeta"),
    confirmAllCashGivingsBtn: $("confirmAllCashGivingsBtn"),
    rejectAllCashGivingsBtn: $("rejectAllCashGivingsBtn"),
    financeCashBody: $("financeCashBody"),
    financeCashDepositsMeta: $("financeCashDepositsMeta"),
    financeCashDepositForm: $("financeCashDepositForm"),
    financeCashDepositAmountInput: $("financeCashDepositAmountInput"),
    financeCashDepositDateInput: $("financeCashDepositDateInput"),
    financeCashDepositStartInput: $("financeCashDepositStartInput"),
    financeCashDepositEndInput: $("financeCashDepositEndInput"),
    financeCashDepositReferenceInput: $("financeCashDepositReferenceInput"),
    financeCashDepositSourceInput: $("financeCashDepositSourceInput"),
    createFinanceCashDepositBtn: $("createFinanceCashDepositBtn"),
    financeCashDepositsBody: $("financeCashDepositsBody"),
    financeAnnualMeta: $("financeAnnualMeta"),
    financeAnnualIncomeTotal: $("financeAnnualIncomeTotal"),
    financeAnnualExpenseTotal: $("financeAnnualExpenseTotal"),
    financeAnnualNetTotal: $("financeAnnualNetTotal"),
    financeAnnualBestMonth: $("financeAnnualBestMonth"),
    financeAnnualBody: $("financeAnnualBody"),
    printAnnualReportBtn: $("printAnnualReportBtn"),
    financeExpenseAuditMeta: $("financeExpenseAuditMeta"),
    financeExpenseAuditBody: $("financeExpenseAuditBody"),
    refreshBudgetBtn: $("refreshBudgetBtn"),
    budgetMeta: $("budgetMeta"),
    budgetMonthInput: $("budgetMonthInput"),
    budgetCategoryInput: $("budgetCategoryInput"),
    budgetAmountInput: $("budgetAmountInput"),
    budgetNotesInput: $("budgetNotesInput"),
    budgetForm: $("budgetForm"),
    saveBudgetBtn: $("saveBudgetBtn"),
    budgetExpenseMeta: $("budgetExpenseMeta"),
    budgetExpensePie: $("budgetExpensePie"),
    budgetTotalAmount: $("budgetTotalAmount"),
    budgetActualAmount: $("budgetActualAmount"),
    budgetRemainingAmount: $("budgetRemainingAmount"),
    budgetRowsBody: $("budgetRowsBody"),
    refreshPayrollBtn: $("refreshPayrollBtn"),
    payrollLockedCard: $("payrollLockedCard"),
    payrollWorkspaceContent: $("payrollWorkspaceContent"),
    operationsLockedCard: $("operationsLockedCard"),
    operationsLockedEyebrow: $("operationsLockedEyebrow"),
    operationsLockedTitle: $("operationsLockedTitle"),
    operationsLockedMessage: $("operationsLockedMessage"),
    operationsLockedFeatures: $("operationsLockedFeatures"),
    payrollActiveEmployees: $("payrollActiveEmployees"),
    payrollGrossMonth: $("payrollGrossMonth"),
    payrollNetMonth: $("payrollNetMonth"),
    payrollApprovedRuns: $("payrollApprovedRuns"),
    payrollEmployeeForm: $("payrollEmployeeForm"),
    payrollEmployeeMemberSelect: $("payrollEmployeeMemberSelect"),
    payrollEmployeeNameInput: $("payrollEmployeeNameInput"),
    payrollEmployeeRoleInput: $("payrollEmployeeRoleInput"),
    payrollEmployeeSalaryInput: $("payrollEmployeeSalaryInput"),
    payrollEmployeePayTypeSelect: $("payrollEmployeePayTypeSelect"),
    payrollEmployeeIdNumberInput: $("payrollEmployeeIdNumberInput"),
    payrollEmployeeDobInput: $("payrollEmployeeDobInput"),
    payrollEmployeeTaxNumberInput: $("payrollEmployeeTaxNumberInput"),
    payrollEmployeeUifNumberInput: $("payrollEmployeeUifNumberInput"),
    payrollEmployeeMedicalDependantsInput: $("payrollEmployeeMedicalDependantsInput"),
    payrollEmployeeRetirementInput: $("payrollEmployeeRetirementInput"),
    payrollEmployeeEmailInput: $("payrollEmployeeEmailInput"),
    payrollEmployeePhoneInput: $("payrollEmployeePhoneInput"),
    payrollEmployeeBankNameInput: $("payrollEmployeeBankNameInput"),
    payrollEmployeeBankHolderInput: $("payrollEmployeeBankHolderInput"),
    payrollEmployeeBankAccountInput: $("payrollEmployeeBankAccountInput"),
    payrollEmployeeBankBranchInput: $("payrollEmployeeBankBranchInput"),
    payrollEmployeePayeExemptInput: $("payrollEmployeePayeExemptInput"),
    payrollEmployeeUifExemptInput: $("payrollEmployeeUifExemptInput"),
    payrollEmployeeSdlExemptInput: $("payrollEmployeeSdlExemptInput"),
    savePayrollEmployeeBtn: $("savePayrollEmployeeBtn"),
    payrollRunForm: $("payrollRunForm"),
    payrollRunTitleInput: $("payrollRunTitleInput"),
    payrollPeriodStartInput: $("payrollPeriodStartInput"),
    payrollPeriodEndInput: $("payrollPeriodEndInput"),
    payrollPayDateInput: $("payrollPayDateInput"),
    payrollRunNotesInput: $("payrollRunNotesInput"),
    payrollSdlEnabledInput: $("payrollSdlEnabledInput"),
    createPayrollRunBtn: $("createPayrollRunBtn"),
    generateEmp201Btn: $("generateEmp201Btn"),
    generateTaxCertificatesBtn: $("generateTaxCertificatesBtn"),
    payrollEmployeesMeta: $("payrollEmployeesMeta"),
    payrollEmployeesBody: $("payrollEmployeesBody"),
    payrollRunsMeta: $("payrollRunsMeta"),
    payrollRunsBody: $("payrollRunsBody"),
    financeRecurringMeta: $("financeRecurringMeta"),
    financeRecurringBody: $("financeRecurringBody"),
    financePledgesMeta: $("financePledgesMeta"),
    financePledgesBody: $("financePledgesBody"),
    financeSection18aMeta: $("financeSection18aMeta"),
    financeSection18aBody: $("financeSection18aBody"),
    financeSection18aTaxYearInput: $("financeSection18aTaxYearInput"),
    refreshSection18aBtn: $("refreshSection18aBtn"),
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
    statementProviderFeeTotal: $("statementProviderFeeTotal"),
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
    statementTicketsProviderFeeTotal: $("statementTicketsProviderFeeTotal"),
    statementTicketsNetReceivedTotal: $("statementTicketsNetReceivedTotal"),
    statementTicketsTotalCharged: $("statementTicketsTotalCharged"),
    statementTicketsTxCount: $("statementTicketsTxCount"),
    statementByFundBody: $("statementByFundBody"),
    statementByMethodBody: $("statementByMethodBody"),
    statementExpenseByCategoryBody: $("statementExpenseByCategoryBody"),
    statementExpenseRowsBody: $("statementExpenseRowsBody"),
    statementReconciliationMeta: $("statementReconciliationMeta"),
    statementReconcilePosted: $("statementReconcilePosted"),
    statementReconcileNeedsAction: $("statementReconcileNeedsAction"),
    statementReconcileDuplicates: $("statementReconcileDuplicates"),
    statementReconcileSkipped: $("statementReconcileSkipped"),
    statementImportRowsMeta: $("statementImportRowsMeta"),
    statementImportRowsBody: $("statementImportRowsBody"),

    refreshFundsBtn: $("refreshFundsBtn"),
    createFundForm: $("createFundForm"),
    fundNameInput: $("fundNameInput"),
    fundCodeInput: $("fundCodeInput"),
    fundActiveInput: $("fundActiveInput"),
    createFundBtn: $("createFundBtn"),
    fundsBody: $("fundsBody"),
    refreshProjectsBtn: $("refreshProjectsBtn"),
    createProjectForm: $("createProjectForm"),
    projectTitleInput: $("projectTitleInput"),
    projectFundSelect: $("projectFundSelect"),
    projectTargetInput: $("projectTargetInput"),
    projectEndsAtInput: $("projectEndsAtInput"),
    projectCoverImageInput: $("projectCoverImageInput"),
    projectCoverFileInput: $("projectCoverFileInput"),
    projectGalleryInput: $("projectGalleryInput"),
    projectImageHelp: $("projectImageHelp"),
    projectSummaryInput: $("projectSummaryInput"),
    projectStoryInput: $("projectStoryInput"),
    projectPublicInput: $("projectPublicInput"),
    createProjectBtn: $("createProjectBtn"),
    projectImagePreview: $("projectImagePreview"),
    projectsBody: $("projectsBody"),
    refreshJobsBtn: $("refreshJobsBtn"),
    createJobForm: $("createJobForm"),
    adminJobIdInput: $("adminJobIdInput"),
    adminJobTitleInput: $("adminJobTitleInput"),
    adminJobEmploymentTypeSelect: $("adminJobEmploymentTypeSelect"),
    adminJobLocationInput: $("adminJobLocationInput"),
    adminJobDepartmentInput: $("adminJobDepartmentInput"),
    adminJobSummaryInput: $("adminJobSummaryInput"),
    adminJobDescriptionInput: $("adminJobDescriptionInput"),
    adminJobRequirementsInput: $("adminJobRequirementsInput"),
    adminJobApplicationUrlInput: $("adminJobApplicationUrlInput"),
    adminJobApplicationEmailInput: $("adminJobApplicationEmailInput"),
    adminJobExpiresAtInput: $("adminJobExpiresAtInput"),
    createJobBtn: $("createJobBtn"),
    resetJobBtn: $("resetJobBtn"),
    jobsBody: $("jobsBody"),
    jobApplicationsBody: $("jobApplicationsBody"),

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
    operationsEventSeatingModeSelect: $("operationsEventSeatingModeSelect"),
    operationsEventSeatingSectionInput: $("operationsEventSeatingSectionInput"),
    operationsEventSeatingRowsInput: $("operationsEventSeatingRowsInput"),
    operationsEventSeatingSeatsPerRowInput: $("operationsEventSeatingSeatsPerRowInput"),
    operationsEventSeatingAutoAssignInput: $("operationsEventSeatingAutoAssignInput"),
    operationsEventIsTicketedInput: $("operationsEventIsTicketedInput"),
    operationsEventNotifyOnPublishInput: $("operationsEventNotifyOnPublishInput"),
    operationsEventDescriptionInput: $("operationsEventDescriptionInput"),
    operationsEventShareMeta: $("operationsEventShareMeta"),
    operationsEventShareBtn: $("operationsEventShareBtn"),
    operationsEventCopyLinkBtn: $("operationsEventCopyLinkBtn"),
    operationsEventOpenPublicLink: $("operationsEventOpenPublicLink"),
    operationsEventSubmitBtn: $("operationsEventSubmitBtn"),
    operationsEventsSearchInput: $("operationsEventsSearchInput"),
    operationsEventsStatusFilter: $("operationsEventsStatusFilter"),
    operationsEventsTicketFilter: $("operationsEventsTicketFilter"),
    operationsEventsClearFiltersBtn: $("operationsEventsClearFiltersBtn"),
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
    communicationsMessagingUsageCard: $("communicationsMessagingUsageCard"),
    communicationsMessagingUsageTitle: $("communicationsMessagingUsageTitle"),
    communicationsMessagingUsageMeta: $("communicationsMessagingUsageMeta"),
    communicationsMessagingUsageBreakdown: $("communicationsMessagingUsageBreakdown"),
    communicationsMessagingUsageRefreshBtn: $("communicationsMessagingUsageRefreshBtn"),
    communicationsBroadcastDialog: $("communicationsBroadcastDialog"),
    communicationsBroadcastDialogCloseBtn: $("communicationsBroadcastDialogCloseBtn"),
    communicationsBroadcastForm: $("communicationsBroadcastForm"),
    communicationsBroadcastTemplateSelect: $("communicationsBroadcastTemplateSelect"),
    communicationsBroadcastTemplateKeySelect: $("communicationsBroadcastTemplateKeySelect"),
    communicationsBroadcastWhatsappInput: $("communicationsBroadcastWhatsappInput"),
    communicationsBroadcastSmsInput: $("communicationsBroadcastSmsInput"),
    communicationsBroadcastInAppInput: $("communicationsBroadcastInAppInput"),
    communicationsBroadcastUsageEstimate: $("communicationsBroadcastUsageEstimate"),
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
    volunteerManageTeamsBtn: $("volunteerManageTeamsBtn"),
    volunteerTeamsLoading: $("volunteerTeamsLoading"),
    volunteerTeamsEmpty: $("volunteerTeamsEmpty"),
    volunteerTeamsGrid: $("volunteerTeamsGrid"),
    volunteerCreateTeamForm: $("volunteerCreateTeamForm"),
    volunteerTeamNameInput: $("volunteerTeamNameInput"),
    volunteerTeamCodeInput: $("volunteerTeamCodeInput"),
    volunteerTeamRoleInput: $("volunteerTeamRoleInput"),
    volunteerTeamJobDescriptionInput: $("volunteerTeamJobDescriptionInput"),
    volunteerCreateTeamBtn: $("volunteerCreateTeamBtn"),
    volunteerAssignMemberForm: $("volunteerAssignMemberForm"),
    volunteerMemberSelect: $("volunteerMemberSelect"),
    volunteerMinistrySelect: $("volunteerMinistrySelect"),
    volunteerRoleSelect: $("volunteerRoleSelect"),
    volunteerRoleTypeSelect: $("volunteerRoleTypeSelect"),
    volunteerStartDateInput: $("volunteerStartDateInput"),
    volunteerTermLengthSelect: $("volunteerTermLengthSelect"),
    volunteerAssignMemberBtn: $("volunteerAssignMemberBtn"),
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
    churchSummary: $("churchSummary"),
    churchForm: $("churchForm"),
    churchNameInput: $("churchNameInput"),
    joinCodeInput: $("joinCodeInput"),
    churchLogoUrlInput: $("churchLogoUrlInput"),
    churchLogoPreviewImg: $("churchLogoPreviewImg"),
    churchLogoPreviewFallback: $("churchLogoPreviewFallback"),
    churchGivingLinkInput: $("churchGivingLinkInput"),
    copyChurchGivingLinkBtn: $("copyChurchGivingLinkBtn"),
    openChurchGivingLinkBtn: $("openChurchGivingLinkBtn"),
    saveChurchBtn: $("saveChurchBtn"),
    section18aSettingsCard: $("section18aSettingsCard"),
    section18aSettingsForm: $("section18aSettingsForm"),
    section18aMeta: $("section18aMeta"),
    section18aStatusBadge: $("section18aStatusBadge"),
    section18aEnabledInput: $("section18aEnabledInput"),
    section18aLegalNameInput: $("section18aLegalNameInput"),
    section18aPboNumberInput: $("section18aPboNumberInput"),
    section18aTaxReferenceInput: $("section18aTaxReferenceInput"),
    section18aReceiptPrefixInput: $("section18aReceiptPrefixInput"),
    section18aSignatoryNameInput: $("section18aSignatoryNameInput"),
    section18aSignatoryTitleInput: $("section18aSignatoryTitleInput"),
    section18aRegisteredAddressInput: $("section18aRegisteredAddressInput"),
    section18aNotesInput: $("section18aNotesInput"),
    saveSection18aSettingsBtn: $("saveSection18aSettingsBtn"),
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

    growthSubscriptionCard: $("growthSubscriptionCard"),
    growthSubscriptionStatusBadge: $("growthSubscriptionStatusBadge"),
    growthSubscriptionMeta: $("growthSubscriptionMeta"),
    growthPlanSelect: $("growthPlanSelect"),
    growthPlanHint: $("growthPlanHint"),
    requestGrowthActivationBtn: $("requestGrowthActivationBtn"),
    cancelGrowthSubscriptionBtn: $("cancelGrowthSubscriptionBtn"),
    refreshGrowthSubscriptionBtn: $("refreshGrowthSubscriptionBtn"),
  };

  if (state.currentTab === "payouts" && el.payoutsPanelMount && el.financePayoutsSection) {
    el.payoutsPanelMount.appendChild(el.financePayoutsSection);
  }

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
    const source = String(tx?.paymentSource || "").toUpperCase();
    const fundName = source === "EVENT_TICKET" ? "Tickets" : tx?.fundName || tx?.fundCode || "-";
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
      if (["manual", "simulated"].includes(String(tx.provider).toLowerCase())) return "PAID";
    }
    return "PAID";
  }

  function isVisibleFinanceTransactionStatus(status) {
    return ["PAID", "CONFIRMED", "RECORDED", "PREPARED", "REFUNDED", "REFUND_REQUESTED"].includes(String(status || "").toUpperCase());
  }

  function statusBadgeClass(status) {
    const s = String(status || "").toLowerCase();
    if (["paid", "complete", "confirmed"].includes(s)) return "paid";
    if (["pending", "prepared", "recorded", "refunded", "refund_requested"].includes(s)) return "pending";
    if (["failed", "cancelled", "rejected", "refund_failed"].includes(s)) return "failed";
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
    state.allowedTabs = normalized.length ? normalized : ["dashboard"];
  }

  function canUseFinanceWorkspace() {
    if (!state.allowedTabs || !state.allowedTabs.length) return true;
    return ["growth", "transactions", "statements", "funds", "qr"].some((tab) => state.allowedTabs.includes(tab));
  }

  function canUseChurchLifeWorkspace() {
    if (!state.allowedTabs || !state.allowedTabs.length) return true;
    return state.allowedTabs.includes("operations") || state.allowedTabs.includes("communications");
  }

  function canUsePayrollWorkspace() {
    if (!state.allowedTabs || !state.allowedTabs.length) return false;
    return state.allowedTabs.includes("payroll");
  }

  function currentPlatformTierCode() {
    return String(state.portalSettings?.platformFee?.tierCode || state.portalSettings?.platformTier?.code || "STARTER")
      .trim()
      .toUpperCase();
  }

  function canUseAdvancedFinanceWorkspace() {
    if (!state.portalSettingsLoaded) return true;
    return ADVANCED_FINANCE_TIER_CODES.has(currentPlatformTierCode());
  }

  function canUseChurchPlusFinanceWorkspace() {
    if (!state.portalSettingsLoaded) return true;
    return CHURCH_PLUS_FINANCE_TIER_CODES.has(currentPlatformTierCode());
  }

  function isAdvancedFinanceView(viewName) {
    return ADVANCED_FINANCE_VIEWS.has(normalizeFinanceView(viewName));
  }

  function lockedModuleForTab(tabName) {
    if (!state.portalSettingsLoaded) return null;
    const key = String(tabName || "").trim().toLowerCase();
    if (key === "payroll" && !canUsePayrollWorkspace()) return "payroll";
    if (ADVANCED_FINANCE_TABS.has(key) && !canUseAdvancedFinanceWorkspace()) return "advanced-finance";
    if ((key === "operations" || key === "communications") && !canUseChurchLifeWorkspace()) return key;
    return null;
  }

  function isLockedModuleTab(tabName) {
    return !!lockedModuleForTab(tabName);
  }

  function firstAllowedTab() {
    const preferred = ["dashboard", "finance", "payroll", "members", "operations", "settings"];
    const match = preferred.find((tab) => isTabAllowed(tab));
    return match || (state.allowedTabs && state.allowedTabs[0]) || "dashboard";
  }

  function isTabAllowed(tabName) {
    const key = String(tabName || "").trim().toLowerCase();
    if (!key) return false;
    if (!state.allowedTabs || !state.allowedTabs.length) return true;
    if (key === "finance" || key === "budget" || key === "payouts") return canUseFinanceWorkspace();
    if (key === "operations" || key === "communications") return canUseChurchLifeWorkspace();
    return state.allowedTabs.includes(key);
  }

  function applyTabVisibility() {
    $$(".nav-link[data-tab]").forEach((btn) => {
      const tab = String(btn.getAttribute("data-tab") || "").trim().toLowerCase();
      const locked = isLockedModuleTab(tab);
      const visible = !tab || isTabAllowed(tab) || locked;
      btn.classList.toggle("hidden", !visible);
      btn.classList.toggle("is-locked", locked);
      if (locked) {
        const label = TAB_TITLE[tab] || "This module";
        btn.setAttribute("title", `${label} starts from Growth`);
        btn.setAttribute("aria-label", `${label} locked on this tier`);
      } else {
        btn.removeAttribute("title");
        btn.removeAttribute("aria-label");
      }
    });

    setFinanceAdvancedLockedState(isAdvancedFinanceView(state.financeView) && !canUseAdvancedFinanceWorkspace(), state.financeView);
    const showLockedModule = isLockedModuleTab(state.currentTab);
    const desired = showLockedModule || isTabAllowed(state.currentTab) ? state.currentTab : firstAllowedTab();
    switchTab(desired, false);
  }

  function pathToTab(pathname) {
    const path = String(pathname || "/admin/").replace(/\/+$/, "") || "/admin";
    if (path === "/admin" || path === "/admin/home") return "dashboard";
    if (path === "/admin/finance/giving-analytics") return "finance";
    if (path === "/admin/finance") return "transactions";
    if (path === "/admin/finance/statements") return "statements";
    if (path === "/admin/finance/funds") return "funds";
    if (path === "/admin/finance/payouts") return "payouts";
    if (path === "/admin/finance/budget") return "budget";
    if (path === "/admin/payroll") return "payroll";
    if (path === "/admin/projects") return "projects";
    if (path === "/admin/jobs") return "jobs";
    if (path === "/admin/finance/qr") return "qr";
    if (path === "/admin/people") return "members";
    if (path === "/admin/church-life") return "operations";
    if (path === "/admin/comms") return "communications";
    if (path === "/admin/setup") return "settings";
    return "dashboard";
  }

  function tabFromLocation() {
    const params = new URLSearchParams(window.location.search || "");
    const queryTab = String(params.get("tab") || "").trim().toLowerCase();
    if (queryTab && isTabAllowed(queryTab)) return queryTab;
    return pathToTab(window.location.pathname);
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

  function statementRowsDateRange(rows) {
    const dates = (Array.isArray(rows) ? rows : [])
      .map((row) => String(row?.date || "").trim())
      .filter((date) => /^\d{4}-\d{2}-\d{2}$/.test(date))
      .sort();
    if (!dates.length) return { from: "", to: "" };
    return { from: dates[0], to: dates[dates.length - 1] };
  }

  function setStatementDateFilterRange(range) {
    const from = String(range?.from || "").trim();
    const to = String(range?.to || "").trim();
    if (!from || !to) return;
    state.statementFilters.from = from;
    state.statementFilters.to = to;
    if (el.statementFromInput) el.statementFromInput.value = from;
    if (el.statementToInput) el.statementToInput.value = to;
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
      throw new Error(`${label} is too large. Use a file smaller than ${Math.round(maxBytes / 1024 / 1024)}MB.`);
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
      if (view === "broadcasts") return ["communicationsViewBroadcasts"];
    }
    return CHURCH_LIFE_VIEW_PANELS[view] || CHURCH_LIFE_VIEW_PANELS.overview;
  }

  function normalizeFinanceView(viewName) {
    const view = String(viewName || "").trim().toLowerCase();
    return FINANCE_VIEWS.includes(view) ? view : "overview";
  }

  function updateFinanceHeroCopy() {
    const currentView = normalizeFinanceView(state.financeView);
    const titles = {
      overview: "Review giving",
      donors: "Giving",
      cash: "Cash",
      expenses: "Expenses",
      reports: "Reports",
    };
    if (el.financeTitle) el.financeTitle.textContent = titles[currentView] || titles.overview;
    if (el.financeMeta) {
      if (isAdvancedFinanceView(currentView) && !canUseAdvancedFinanceWorkspace()) {
        el.financeMeta.textContent = "Growth unlocks cash reconciliation, expenses, budgets, and reports. Church+ adds pledges, Section 18A, and audit history.";
        el.financeMeta.hidden = false;
      } else {
        el.financeMeta.textContent = "";
        el.financeMeta.hidden = true;
      }
    }
  }

  function financeLockedCopy(viewName = state.financeView) {
    const tier = currentPlatformTierLabel();
    const view = normalizeFinanceView(viewName);
    if (view === "cash") {
      return {
        title: `Cash finance is locked on ${tier}`,
        message: "Upgrade this church to Growth to verify cash giving, reconcile deposits, and track Sunday cash safely.",
        features: ["Cash verification", "Deposit matching", "Bulk actions", "Reconciliation"],
      };
    }
    if (view === "expenses") {
      return {
        title: `Expenses are locked on ${tier}`,
        message: "Upgrade this church to Growth to record expenses, attach receipts, approve, reject, and void expense lines.",
        features: ["Expenses", "Receipts", "Approvals", "Audit trail"],
      };
    }
    if (view === "reports") {
      return {
        title: `Finance reports are locked on ${tier}`,
        message: "Upgrade this church to Growth for annual summaries. Church+ adds pledges, Section 18A certificates, and expense audit history.",
        features: ["Annual summary", "Pledges on Church+", "Section 18A on Church+", "Audit logs on Church+"],
      };
    }
    return {
      title: `Advanced finance is locked on ${tier}`,
      message: "Upgrade this church to Growth to use cash reconciliation, expenses, budgets, and reports. Church+ adds governance finance.",
      features: ["Cash", "Expenses", "Budgets", "Reports"],
    };
  }

  function setFinanceAdvancedLockedState(locked, viewName = state.financeView) {
    el.financeAdvancedLockedCard?.classList.toggle("hidden", !locked);
    $$(".finance-advanced-only").forEach((node) => node.classList.toggle("hidden", !canUseAdvancedFinanceWorkspace()));
    $$(".finance-church-plus-only").forEach((node) => node.classList.toggle("hidden", !canUseChurchPlusFinanceWorkspace()));
    $$("[data-finance-advanced='true']").forEach((node) => {
      const lockedControl = !canUseAdvancedFinanceWorkspace();
      node.classList.toggle("is-locked", lockedControl);
      if (lockedControl) node.setAttribute("title", "Growth required");
      else node.removeAttribute("title");
    });
    if (!locked) return;

    const copy = financeLockedCopy(viewName);
    if (el.financeAdvancedLockedEyebrow) el.financeAdvancedLockedEyebrow.textContent = "Growth required";
    if (el.financeAdvancedLockedTitle) el.financeAdvancedLockedTitle.textContent = copy.title;
    if (el.financeAdvancedLockedMessage) el.financeAdvancedLockedMessage.textContent = copy.message;
    renderLockFeaturePills(el.financeAdvancedLockedFeatures, copy.features);
  }

  function syncFinanceViewUi() {
    const currentView = normalizeFinanceView(state.financeView);
    state.financeView = currentView;
    updateFinanceHeroCopy();
    const advancedLocked = isAdvancedFinanceView(currentView) && !canUseAdvancedFinanceWorkspace();
    setFinanceAdvancedLockedState(advancedLocked, currentView);
    $$("[data-finance-view]").forEach((button) => {
      const targetView = normalizeFinanceView(button.getAttribute("data-finance-view"));
      const isActive = state.currentTab === "finance" && targetView === currentView;
      button.classList.toggle("is-active", isActive);
      button.classList.toggle("a", isActive);
      button.setAttribute("aria-selected", isActive ? "true" : "false");
    });
    const visiblePanelIds = new Set(advancedLocked ? [] : FINANCE_VIEW_PANELS[currentView] || FINANCE_VIEW_PANELS.overview);
    if (!canUseAdvancedFinanceWorkspace()) visiblePanelIds.delete("financeViewPlans");
    $$(".finance-view").forEach((panel) => {
      panel.classList.toggle("hidden", !visiblePanelIds.has(panel.id));
    });
  }

  function enhanceFinanceSubnavs() {
    const viewItems = [
      ["overview", "Overview"],
      ["donors", "Giving"],
      ["cash", "Cash"],
      ["expenses", "Expenses"],
      ["reports", "Reports"],
    ];
    $$(".admin-finance-subnav").forEach((nav) => {
      if (nav.querySelector("[data-finance-view]")) return;
      const overviewButton = nav.querySelector('[data-jump-tab="finance"]');
      if (!overviewButton) return;
      overviewButton.setAttribute("data-finance-view", "overview");
      let insertAfter = overviewButton;
      viewItems.slice(1).forEach(([view, label]) => {
        const button = document.createElement("button");
        button.className = "btn ghost workspace-tab";
        button.type = "button";
        button.dataset.jumpTab = "finance";
        button.dataset.financeView = view;
        if (isAdvancedFinanceView(view)) button.dataset.financeAdvanced = "true";
        button.textContent = label;
        insertAfter.insertAdjacentElement("afterend", button);
        insertAfter = button;
      });
    });
  }

  function setFinanceView(viewName) {
    state.financeView = normalizeFinanceView(viewName);
    syncFinanceViewUi();
  }

  function syncFinancePayoutPlacement(tabName = state.currentTab) {
    if (!el.financePayoutsSection) return;
    if (tabName === "payouts" && el.payoutsPanelMount) {
      el.payoutsPanelMount.appendChild(el.financePayoutsSection);
      return;
    }
    if (el.financeViewPayouts) {
      el.financeViewPayouts.appendChild(el.financePayoutsSection);
    }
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
      el.operationsMeta.textContent = "Volunteer governance, rota planning, ministries, and reviews stay together here.";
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
    if (["finance", "growth", "transactions", "statements", "funds", "budget", "qr"].includes(tabName)) return "finance";
    return tabName;
  }

  function kickerForTab(tabName) {
    const navTab = navTabFor(tabName);
    if (navTab === "dashboard") return "Admin Portal";
    if (navTab === "finance") return "Giving & Payments";
    if (navTab === "payouts") return "Giving & Payments";
    if (navTab === "payroll") return "Payroll";
    if (navTab === "projects") return "Church Projects";
    if (navTab === "jobs") return "Church Jobs";
    if (navTab === "members") return "People & Roles";
    if (navTab === "operations") return "Church Life";
    if (navTab === "communications") return "Comms & Follow-up";
    if (navTab === "settings") return "Church Setup";
    return "Control Center";
  }

  function workspaceDockConfigForTab(tabName) {
    const navTab = navTabFor(tabName);
    if (navTab === "dashboard" || navTab === "finance" || navTab === "payouts" || navTab === "operations" || navTab === "communications") return null;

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
    const tasks = [
      loadGrowthSubscription(),
      loadAdminWhatsAppConsent(),
      loadAdminPushTokens(),
      loadSettingsDeviceAccounts(),
    ];
    if (canUseChurchPlusFinanceWorkspace()) tasks.push(loadSection18aSettings());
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
    if (tabName === "payouts") {
      await loadFinancePayouts();
      return;
    }
    if (tabName === "budget") {
      if (!canUseAdvancedFinanceWorkspace()) {
        state.financeView = "reports";
        switchTab("finance", true);
        return;
      }
      await loadFinanceBudget();
      return;
    }
    if (tabName === "payroll") {
      if (!canUsePayrollWorkspace()) {
        renderPayrollLockedWorkspace();
        return;
      }
      await loadPayrollWorkspace();
      return;
    }
    if (tabName === "projects") {
      await Promise.all([loadFunds(), loadProjects()]);
      return;
    }
    if (tabName === "jobs") {
      await Promise.all([loadJobs(), loadJobApplications()]);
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
      if (!canUseChurchLifeWorkspace()) {
        renderOperationsLockedWorkspace("operations");
        return;
      }
      await loadOperationsWorkspace();
      return;
    }
    if (tabName === "communications") {
      if (!canUseChurchLifeWorkspace()) {
        renderOperationsLockedWorkspace("communications");
        return;
      }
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
    const showLockedModule = isLockedModuleTab(requested);
    const resolved = isTabAllowed(requested) || showLockedModule ? requested : firstAllowedTab();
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
    if (resolved === "finance") syncFinanceViewUi();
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
      const targetFinanceView = String(btn.getAttribute("data-finance-view") || "").trim();
      const active = targetTab === "finance" && targetFinanceView
        ? resolved === "finance" && normalizeFinanceView(targetFinanceView) === state.financeView
        : targetTab === resolved;
      btn.classList.toggle("is-active", active);
      btn.classList.toggle("a", active);
    });

    $$(".panel[id^='panel-']").forEach((panel) => {
      panel.classList.toggle("hidden", panel.id !== `panel-${activePanelTab}`);
    });
    syncFinancePayoutPlacement(resolved);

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
    if (el.createProjectForm) el.createProjectForm.classList.toggle("hidden", !canManageFunds);
    if (el.createJobForm) el.createJobForm.classList.toggle("hidden", !canManageFunds);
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

  function showGrowthSubscriptionCard(show) {
    if (!el.growthSubscriptionCard) return;
    el.growthSubscriptionCard.classList.toggle("hidden", !show);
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
        platformFee: data?.platformFee || null,
        platformTier: data?.platformTier || null,
      });
      renderPlatformFeeTierMeta(data?.platformFee || null);

      applyTabVisibility();

      const canEdit = isChurchAdminRole(state.profile?.role);
      showAccountantAccessCard(canEdit);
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
      renderPlatformFeeTierMeta(null);
      applyTabVisibility();

      // If church isn't linked yet, hide the config card to avoid confusion.
      const msg = String(err?.message || "");
      if (msg.toLowerCase().includes("join a church")) {
        showAccountantAccessCard(false);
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

  function renderSection18aSettings(settings = {}) {
    const data = settings && typeof settings === "object" ? settings : {};
    state.section18aSettings = data;
    const enabled = data.section18aEnabled === true;
    if (el.section18aEnabledInput) el.section18aEnabledInput.checked = enabled;
    if (el.section18aLegalNameInput) el.section18aLegalNameInput.value = data.legalName || "";
    if (el.section18aPboNumberInput) el.section18aPboNumberInput.value = data.pboNumber || "";
    if (el.section18aTaxReferenceInput) el.section18aTaxReferenceInput.value = data.taxReference || "";
    if (el.section18aReceiptPrefixInput) el.section18aReceiptPrefixInput.value = data.receiptPrefix || "";
    if (el.section18aSignatoryNameInput) el.section18aSignatoryNameInput.value = data.signatoryName || "";
    if (el.section18aSignatoryTitleInput) el.section18aSignatoryTitleInput.value = data.signatoryTitle || "";
    if (el.section18aRegisteredAddressInput) el.section18aRegisteredAddressInput.value = data.registeredAddress || "";
    if (el.section18aNotesInput) el.section18aNotesInput.value = data.notes || "";
    if (el.section18aStatusBadge) {
      el.section18aStatusBadge.className = enabled ? "badge active" : "badge inactive";
      el.section18aStatusBadge.textContent = enabled ? "Configured" : "Not enabled";
    }
    if (el.section18aMeta) {
      const updated = data.updatedAt ? ` Last updated ${formatDateTime(data.updatedAt)}.` : "";
      el.section18aMeta.textContent = enabled
        ? `Section 18A details are captured for certificate preparation.${updated}`
        : "Capture tax-certificate details only for churches that are eligible to issue Section 18A certificates.";
    }
  }

  async function loadSection18aSettings() {
    if (!el.section18aSettingsCard) return;
    try {
      const data = await apiRequest("/api/admin/section18a/settings");
      renderSection18aSettings(data?.settings || {});
    } catch (err) {
      renderSection18aSettings({});
      if (el.section18aMeta) {
        el.section18aMeta.textContent = err?.message || "Section 18A settings are unavailable right now.";
      }
    }
  }

  function readSection18aSettingsPayload() {
    return {
      section18aEnabled: !!el.section18aEnabledInput?.checked,
      legalName: String(el.section18aLegalNameInput?.value || "").trim(),
      pboNumber: String(el.section18aPboNumberInput?.value || "").trim(),
      taxReference: String(el.section18aTaxReferenceInput?.value || "").trim(),
      receiptPrefix: String(el.section18aReceiptPrefixInput?.value || "").trim(),
      signatoryName: String(el.section18aSignatoryNameInput?.value || "").trim(),
      signatoryTitle: String(el.section18aSignatoryTitleInput?.value || "").trim(),
      registeredAddress: String(el.section18aRegisteredAddressInput?.value || "").trim(),
      notes: String(el.section18aNotesInput?.value || "").trim(),
    };
  }

  async function onSaveSection18aSettings(event) {
    event.preventDefault();
    const payload = readSection18aSettingsPayload();
    setBusy(el.saveSection18aSettingsBtn, true, "Saving...", "Save Section 18A details");
    try {
      const data = await apiRequest("/api/admin/section18a/settings", {
        method: "PATCH",
        body: payload,
      });
      renderSection18aSettings(data?.settings || payload);
      toast("Section 18A details saved.", "success");
    } catch (err) {
      toast(err.message || "Could not save Section 18A details.", "error");
    } finally {
      setBusy(el.saveSection18aSettingsBtn, false, "Saving...", "Save Section 18A details");
    }
  }

  function updateFundSelects() {
    const targets = [
      { select: el.txFundSelect, placeholder: "All funds" },
      { select: el.qrFundSelect, placeholder: "Select a fund" },
      { select: el.financeRecurringFundSelect, placeholder: "Select a fund" },
      { select: el.financeGivingLinkFundSelect, placeholder: "Select a fund" },
      { select: el.projectFundSelect, placeholder: "Select project fund" },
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

  async function loadProjects() {
    if (!el.projectsBody) return;
    renderSkeletonRows(el.projectsBody, 9, 3);
    try {
      const data = await apiRequest("/api/admin/projects");
      state.projects = Array.isArray(data?.projects) ? data.projects : [];
      if (!state.projects.length) {
        renderEmpty(el.projectsBody, 9, "No projects submitted yet.");
        return;
      }
      renderRowsWithFragment(
        el.projectsBody,
        state.projects.map((project) => {
          const tr = document.createElement("tr");
          const status = String(project.status || "").toLowerCase();
          tr.appendChild(createTableCell(project.title || "-"));
          tr.appendChild(createTableCell(project.fundName || project.fundCode || "-"));
          tr.appendChild(createTableCell(formatProjectTargetAmount(project.targetAmount)));
          tr.appendChild(createTableCell(formatMoney(project.raisedAmount || 0)));
          const statusTd = document.createElement("td");
          const displayStatus = status === "rejected" ? "pending" : status || "approved";
          statusTd.appendChild(createBadgeNode(displayStatus, displayStatus === "pending" ? "Pending" : (project.status || "Approved")));
          tr.appendChild(statusTd);
          tr.appendChild(createTableCell(project.visibility === "PUBLIC" ? "Public" : "Church"));
          tr.appendChild(createTableCell(project.endsAt ? formatDate(project.endsAt) : "No target date"));
          tr.appendChild(createTableCell(project.reviewComment || (["pending", "rejected"].includes(status) ? "Pending review" : "-")));
          const actionsTd = document.createElement("td");
          actionsTd.className = "actions-cell";
          if (projectRecordImages(project).length) {
            const previewButton = document.createElement("button");
            previewButton.type = "button";
            previewButton.className = "btn ghost";
            previewButton.dataset.action = "preview-project-pictures";
            previewButton.dataset.id = project.id;
            previewButton.textContent = "Preview";
            actionsTd.appendChild(previewButton);
          }
          if (["pending", "rejected", "draft"].includes(status)) {
            const editButton = document.createElement("button");
            editButton.type = "button";
            editButton.className = "btn ghost";
            editButton.dataset.action = "edit-project";
            editButton.dataset.id = project.id;
            editButton.textContent = "Edit";
            actionsTd.appendChild(editButton);
          } else if (String(project.visibility || "").toUpperCase() === "PUBLIC") {
            const shareButton = document.createElement("button");
            shareButton.type = "button";
            shareButton.className = "btn ghost";
            shareButton.dataset.action = "share-project";
            shareButton.dataset.id = project.id;
            shareButton.textContent = "Share";
            actionsTd.appendChild(shareButton);
          } else {
            const locked = document.createElement("span");
            locked.className = "meta-line";
            locked.textContent = "Locked";
            actionsTd.appendChild(locked);
          }
          tr.appendChild(actionsTd);
          return tr;
        })
      );
    } catch (err) {
      state.projects = [];
      renderEmpty(el.projectsBody, 9, err?.message || "Could not load projects.");
    }
  }

  function formatJobEmploymentType(value) {
    const key = String(value || "").trim().toUpperCase();
    const map = {
      FULL_TIME: "Full-time",
      PART_TIME: "Part-time",
      CONTRACT: "Contract",
      INTERNSHIP: "Internship",
      VOLUNTEER: "Volunteer",
    };
    return map[key] || "Full-time";
  }

  function jobStatusLabel(value) {
    const key = String(value || "DRAFT").trim().toUpperCase();
    if (key === "PUBLISHED") return "Published";
    if (key === "CLOSED") return "Closed";
    return "Pending review";
  }

  function jobStatusClass(value) {
    const key = String(value || "DRAFT").trim().toUpperCase();
    if (key === "PUBLISHED") return "paid";
    if (key === "CLOSED") return "failed";
    return "pending";
  }

  function publicJobUrl(job) {
    const slug = String(job?.slug || "").trim();
    if (!slug) return "";
    return `https://churpay.com/jobs/${encodeURIComponent(slug)}`;
  }

  async function loadJobs() {
    if (!el.jobsBody) return;
    renderSkeletonRows(el.jobsBody, 7, 3);
    try {
      const data = await apiRequest("/api/admin/jobs");
      state.jobs = Array.isArray(data?.jobs) ? data.jobs : [];
      if (!state.jobs.length) {
        renderEmpty(el.jobsBody, 7, "No church jobs submitted yet.");
        return;
      }
      renderRowsWithFragment(
        el.jobsBody,
        state.jobs.map((job) => {
          const tr = document.createElement("tr");
          const status = String(job.status || "DRAFT").toUpperCase();
          const titleNode = document.createElement("div");
          titleNode.appendChild(document.createTextNode(job.title || "-"));
          if (job.department) titleNode.appendChild(createMetaLineNode(job.department));
          if (Number(job.applicationCount || 0) > 0) {
            titleNode.appendChild(createMetaLineNode(`${Number(job.applicationCount || 0)} application${Number(job.applicationCount || 0) === 1 ? "" : "s"}`));
          }
          tr.appendChild(createTableCell(titleNode));
          tr.appendChild(createTableCell(formatJobEmploymentType(job.employmentType)));
          const statusTd = document.createElement("td");
          statusTd.appendChild(createBadgeNode(jobStatusClass(status), jobStatusLabel(status)));
          tr.appendChild(statusTd);
          tr.appendChild(createTableCell(job.location || "-"));
          tr.appendChild(createTableCell(job.expiresAt ? formatDate(job.expiresAt) : "No closing date"));
          tr.appendChild(createTableCell(job.applicationEmail || job.applicationUrl || "-"));
          const actionsTd = document.createElement("td");
          actionsTd.className = "actions-cell";
          const editBtn = document.createElement("button");
          editBtn.type = "button";
          editBtn.className = "btn ghost";
          editBtn.dataset.action = "edit-job";
          editBtn.dataset.id = job.id;
          editBtn.textContent = "Edit";
          actionsTd.appendChild(editBtn);
          if (status === "PUBLISHED") {
            const shareBtn = document.createElement("button");
            shareBtn.type = "button";
            shareBtn.className = "btn ghost";
            shareBtn.dataset.action = "share-job";
            shareBtn.dataset.id = job.id;
            shareBtn.textContent = "Share";
            const closeBtn = document.createElement("button");
            closeBtn.type = "button";
            closeBtn.className = "btn ghost danger";
            closeBtn.dataset.action = "close-job";
            closeBtn.dataset.id = job.id;
            closeBtn.textContent = "Close";
            actionsTd.append(shareBtn, closeBtn);
          }
          tr.appendChild(actionsTd);
          return tr;
        })
      );
    } catch (err) {
      state.jobs = [];
      renderEmpty(el.jobsBody, 7, err?.message || "Could not load church jobs.");
    }
  }

  async function loadJobApplications() {
    if (!el.jobApplicationsBody) return;
    renderSkeletonRows(el.jobApplicationsBody, 6, 3);
    try {
      const data = await apiRequest("/api/admin/jobs/applications?limit=50");
      state.jobApplications = Array.isArray(data?.applications) ? data.applications : [];
      if (!state.jobApplications.length) {
        renderEmpty(el.jobApplicationsBody, 6, "No job applications yet.");
        return;
      }
      renderRowsWithFragment(
        el.jobApplicationsBody,
        state.jobApplications.map((application) => {
          const tr = document.createElement("tr");
          tr.appendChild(createTableCell(application.jobTitle || "-"));

          const applicantNode = document.createElement("div");
          applicantNode.appendChild(document.createTextNode(application.fullName || "-"));
          if (application.cvFilename) applicantNode.appendChild(createMetaLineNode(application.cvFilename));
          tr.appendChild(createTableCell(applicantNode));

          const contactNode = document.createElement("div");
          contactNode.appendChild(document.createTextNode(application.email || "-"));
          if (application.phone) contactNode.appendChild(createMetaLineNode(application.phone));
          tr.appendChild(createTableCell(contactNode));

          const message = String(application.message || "").trim();
          tr.appendChild(createTableCell(message ? (message.length > 140 ? `${message.slice(0, 140)}...` : message) : "-"));
          tr.appendChild(createTableCell(formatDate(application.createdAt)));

          const cvTd = document.createElement("td");
          const downloadBtn = document.createElement("button");
          downloadBtn.type = "button";
          downloadBtn.className = "btn ghost";
          downloadBtn.dataset.action = "download-job-cv";
          downloadBtn.dataset.id = application.id;
          downloadBtn.textContent = "Download";
          cvTd.appendChild(downloadBtn);
          tr.appendChild(cvTd);
          return tr;
        })
      );
    } catch (err) {
      state.jobApplications = [];
      renderEmpty(el.jobApplicationsBody, 6, err?.message || "Could not load job applications.");
    }
  }

  async function downloadJobApplicationCv(applicationId) {
    const id = String(applicationId || "").trim();
    if (!id) return;
    const response = await fetch(`/api/admin/jobs/applications/${encodeURIComponent(id)}/cv`, {
      headers: { Authorization: `Bearer ${state.token}` },
    });
    if (!response.ok) {
      const text = await response.text();
      const json = parseJsonSafe(text);
      throw new Error((json && json.error) || "Could not download CV");
    }
    const blob = await response.blob();
    const disposition = response.headers.get("Content-Disposition") || "";
    const filenameMatch = disposition.match(/filename="?([^"]+)"?/i);
    const filename = filenameMatch?.[1] || `candidate-cv-${id.slice(0, 8)}`;
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = filename;
    document.body.appendChild(anchor);
    anchor.click();
    anchor.remove();
    URL.revokeObjectURL(url);
  }

  function setProjectImageUrls(urls) {
    const clean = [];
    const seen = new Set();
    (Array.isArray(urls) ? urls : []).forEach((url) => {
      const value = String(url || "").trim();
      if (!value || seen.has(value)) return;
      seen.add(value);
      clean.push(value);
    });
    const limited = clean.slice(0, 6);
    if (el.projectCoverImageInput) el.projectCoverImageInput.value = limited[0] || "";
    if (el.projectGalleryInput) el.projectGalleryInput.value = limited.slice(1).join("\n");
    if (el.projectImageHelp) {
      el.projectImageHelp.textContent = limited.length
        ? `${limited.length} picture${limited.length === 1 ? "" : "s"} ready. Uploaded order is kept; the first picture is the cover.`
        : "Add up to 6 clear pictures. ChurPay optimizes uploads before publishing.";
    }
    syncProjectImagePreview();
  }

  function getProjectInlineImagePayloadLength(urls = []) {
    return (Array.isArray(urls) ? urls : []).reduce((total, url) => {
      const value = String(url || "").trim();
      return value.startsWith("data:image/") ? total + value.length : total;
    }, 0);
  }

  function assertProjectImagePayloadFits(urls = []) {
    if (getProjectInlineImagePayloadLength(urls) > PROJECT_IMAGE_TOTAL_DATA_URL_MAX_LENGTH) {
      throw new Error("Project pictures are too large together. Remove one picture or use public image URLs.");
    }
  }

  async function compressProjectImageFile(file) {
    if (!(file instanceof File)) throw new Error("Choose a project picture first.");
    if (!/^image\/(png|jpe?g|webp)$/i.test(String(file.type || ""))) {
      throw new Error("Use a PNG, JPG, or WebP project picture.");
    }
    if (file.size > PROJECT_IMAGE_SOURCE_MAX_BYTES) {
      throw new Error("Project pictures must be 20MB or smaller.");
    }

    const image = await loadImageElementFromFile(file);
    const canvas = document.createElement("canvas");
    const context = canvas.getContext("2d");
    if (!context) {
      throw new Error("This browser cannot prepare the project picture.");
    }

    const strategies = [
      { maxWidth: 1280, quality: 0.82 },
      { maxWidth: 1080, quality: 0.78 },
      { maxWidth: 900, quality: 0.74 },
      { maxWidth: 720, quality: 0.7 },
      { maxWidth: 600, quality: 0.66 },
      { maxWidth: 480, quality: 0.62 },
      { maxWidth: 360, quality: 0.58 },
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
      if (dataUrl.length <= PROJECT_IMAGE_DATA_URL_MAX_LENGTH) {
        return dataUrl;
      }
    }

    throw new Error("This project picture is too large to upload here. Use an image URL or a smaller picture.");
  }

  function syncProjectImagePreview() {
    if (!el.projectImagePreview) return;
    const urls = getProjectImageUrls();
    const url = urls[0] || "";
    el.projectImagePreview.classList.toggle("has-image", !!url);
    el.projectImagePreview.replaceChildren();
    if (!url) {
      const label = document.createElement("span");
      label.textContent = "Project picture preview";
      el.projectImagePreview.appendChild(label);
      return;
    }
    const cover = document.createElement("img");
    cover.className = "project-image-cover";
    cover.src = url;
    cover.alt = "Project cover preview";
    cover.loading = "lazy";
    el.projectImagePreview.appendChild(cover);
    const label = document.createElement("span");
    label.textContent = urls.length > 1 ? `${urls.length} pictures` : "Preview";
    el.projectImagePreview.appendChild(label);
    const strip = document.createElement("div");
    strip.className = "project-image-strip";
    urls.slice(0, 6).forEach((item, index) => {
      const thumb = document.createElement("button");
      thumb.type = "button";
      thumb.className = `project-image-thumb${index === 0 ? " is-cover" : ""}`;
      thumb.dataset.projectImageIndex = String(index);
      thumb.title = index === 0 ? "Cover picture" : `Project picture ${index + 1}`;
      thumb.setAttribute("aria-label", index === 0 ? "Cover picture" : `Project picture ${index + 1}`);
      const thumbImg = document.createElement("img");
      thumbImg.src = item;
      thumbImg.alt = index === 0 ? "Cover picture" : `Project picture ${index + 1}`;
      thumbImg.loading = "lazy";
      thumb.appendChild(thumbImg);
      const remove = document.createElement("span");
      remove.className = "project-image-remove";
      remove.dataset.projectImageRemove = String(index);
      remove.textContent = "×";
      thumb.appendChild(remove);
      strip.appendChild(thumb);
    });
    el.projectImagePreview.appendChild(strip);
  }

  function splitProjectImageText(value) {
    return String(value || "")
      .split(/\n+/)
      .map((item) => item.trim())
      .filter(Boolean);
  }

  function getProjectImageUrls() {
    const items = [
      String(el.projectCoverImageInput?.value || "").trim(),
      ...splitProjectImageText(el.projectGalleryInput?.value || ""),
    ].filter(Boolean);
    const seen = new Set();
    return items.filter((item) => {
      if (seen.has(item)) return false;
      seen.add(item);
      return true;
    }).slice(0, 6);
  }

  function projectRecordImages(project = {}) {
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

  async function onProjectCoverFileChange() {
    const existing = getProjectImageUrls();
    const files = Array.from(el.projectCoverFileInput?.files || [])
      .filter((file) => file instanceof File)
      .slice(0, Math.max(0, 6 - existing.length));
    if (!files.length) return;
    try {
      const dataUrls = [];
      for (const file of files) {
        if (el.projectImageHelp) el.projectImageHelp.textContent = `Preparing ${file.name} (${formatFileSize(file.size)})...`;
        const dataUrl = await compressProjectImageFile(file);
        const nextUrls = [...existing, ...dataUrls, dataUrl];
        assertProjectImagePayloadFits(nextUrls);
        dataUrls.push(dataUrl);
      }
      setProjectImageUrls([...existing, ...dataUrls]);
      if (el.projectCoverFileInput) el.projectCoverFileInput.value = "";
      toast(`${dataUrls.length} project picture${dataUrls.length === 1 ? "" : "s"} ready.`, "success");
    } catch (err) {
      if (el.projectCoverFileInput) el.projectCoverFileInput.value = "";
      if (el.projectImageHelp) el.projectImageHelp.textContent = "Choose up to 6 PNG, JPG, or WebP images. Very large pictures are optimized automatically.";
      toast(err.message || "Could not upload project picture.", "error");
    }
  }

  function onProjectImagePreviewClick(event) {
    const removeEl = event.target.closest("[data-project-image-remove]");
    const thumbEl = event.target.closest("[data-project-image-index]");
    const urls = getProjectImageUrls();
    if (removeEl) {
      const rawIndex = removeEl.getAttribute("data-project-image-remove");
      const index = Number(rawIndex);
      if (!Number.isInteger(index)) return;
      urls.splice(index, 1);
      setProjectImageUrls(urls);
      return;
    }
    if (thumbEl) {
      const index = Number(thumbEl.getAttribute("data-project-image-index"));
      openProjectPicturePreview(String(el.projectTitleInput?.value || "Project pictures").trim(), urls, Number.isInteger(index) ? index : 0);
      return;
    }
    if (event.target.closest(".project-image-cover")) {
      openProjectPicturePreview(String(el.projectTitleInput?.value || "Project pictures").trim(), urls, 0);
    }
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
    const todayIso = isoTodayLocal();
    const weekStartDate = new Date(now);
    weekStartDate.setDate(now.getDate() - 6);
    const weekStartIso = localIsoDateFromValue(weekStartDate);
    const monthStartIso = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, "0")}-01`;

    let todayTotal = 0;
    let weekTotal = 0;
    let monthTotal = 0;
    const donors = new Set();

    tx.forEach((row) => {
      const status = parseTransactionStatus(row);
      if (!isVisibleFinanceTransactionStatus(status)) return;

      const amount = Number(row.amount || 0);
      const givingDateIso = transactionGivingDateIso(row);
      if (!Number.isFinite(amount) || !givingDateIso) return;

      if (givingDateIso === todayIso) todayTotal += amount;
      if (givingDateIso >= weekStartIso) weekTotal += amount;
      if (givingDateIso >= monthStartIso) monthTotal += amount;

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

  function localIsoDateFromValue(value) {
    const direct = String(value || "").trim();
    if (!direct) return "";
    if (/^\d{4}-\d{2}-\d{2}$/.test(direct)) return direct;
    const parsed = new Date(direct);
    if (Number.isNaN(parsed.getTime())) return "";
    const yyyy = parsed.getFullYear();
    const mm = String(parsed.getMonth() + 1).padStart(2, "0");
    const dd = String(parsed.getDate()).padStart(2, "0");
    return `${yyyy}-${mm}-${dd}`;
  }

  function transactionGivingDateIso(row = {}) {
    return [
      row.serviceDate,
      row.donationDate,
      row.incomeDate,
      row.transactionDate,
      row.paidAt,
      row.confirmedAt,
      row.completedAt,
      row.createdAt,
      row.created_at,
    ]
      .map(localIsoDateFromValue)
      .find(Boolean) || "";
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
        tr.appendChild(createTableCell(createTransactionFundNode(tx)));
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
    ]);
    const stats = calculateDashboardStats();
    renderDashboardStats(stats);
    renderHomeDashboard(stats);
    renderDashboardRecent();
    renderChart(stats);

    window.setTimeout(() => {
      Promise.all([
        loadHomeVisitorFollowupPreview(),
        loadHomePrayerRequests(),
        loadHomeOperationsOverview(),
        loadHomeServices(),
        loadHomeChildrenCheckins(),
        loadHomeAttendanceData(),
      ])
        .then(() => {
          const refreshedStats = calculateDashboardStats();
          renderHomeDashboard(refreshedStats);
          renderChart(refreshedStats);
        })
        .catch((err) => {
          console.warn("[admin] deferred dashboard load failed", err?.message || err);
        });
    }, 80);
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

    const maxValueRaw = Math.max(1, ...data.map((row) => Math.max(Number(row?.income || 0), Number(row?.expenses || 0))));
    const maxValue = Math.ceil(maxValueRaw / 100) * 100 || maxValueRaw;
    const totalIncome = data.reduce((sum, row) => sum + Number(row?.income || 0), 0);
    const totalExpenses = data.reduce((sum, row) => sum + Number(row?.expenses || 0), 0);
    const totalNet = totalIncome - totalExpenses;
    const shell = document.createElement("div");
    shell.className = "finance-chart-shell";

    const summary = document.createElement("div");
    summary.className = "finance-chart-summary";
    const summaryLabel = document.createElement("span");
    summaryLabel.textContent = "Net movement";
    const summaryValue = document.createElement("strong");
    summaryValue.className = totalNet < 0 ? "is-negative" : "";
    summaryValue.textContent = formatMoney(totalNet);
    const summaryMeta = document.createElement("small");
    summaryMeta.textContent = `${formatMoney(totalIncome)} income · ${formatMoney(totalExpenses)} expenses`;
    summary.append(summaryLabel, summaryValue, summaryMeta);

    const chart = document.createElement("div");
    chart.className = "finance-column-chart";
    const axis = document.createElement("div");
    axis.className = "finance-chart-axis";
    [1, 0.75, 0.5, 0.25, 0].forEach((ratio) => {
      const tick = document.createElement("span");
      tick.textContent = formatMoney(maxValue * ratio).replace(".00", "");
      axis.appendChild(tick);
    });
    const plot = document.createElement("div");
    plot.className = "finance-chart-plot";
    [25, 50, 75, 100].forEach((top) => {
      const gridLine = document.createElement("span");
      gridLine.className = "finance-chart-gridline";
      gridLine.style.top = `${top}%`;
      plot.appendChild(gridLine);
    });

    data.forEach((row) => {
      const income = Number(row?.income || 0);
      const expenses = Number(row?.expenses || 0);
      const net = Number(row?.net || 0);
      const monthLabel = formatMonthLabel(row?.monthStart);
      const shortMonthLabel = monthLabel.replace(/\s+\d{4}$/u, "");
      const item = document.createElement("div");
      item.className = "finance-chart-month";
      item.tabIndex = 0;

      const bars = document.createElement("div");
      bars.className = "finance-chart-bars";

      const incomeBar = document.createElement("span");
      incomeBar.className = "finance-chart-bar income";
      incomeBar.style.height = `${Math.max(income > 0 ? 7 : 0, Math.round((income / maxValue) * 100))}%`;
      incomeBar.title = `${monthLabel} income ${formatMoney(income)}`;

      const expenseBar = document.createElement("span");
      expenseBar.className = "finance-chart-bar expense";
      expenseBar.style.height = `${Math.max(expenses > 0 ? 7 : 0, Math.round((expenses / maxValue) * 100))}%`;
      expenseBar.title = `${monthLabel} expenses ${formatMoney(expenses)}`;

      bars.append(incomeBar, expenseBar);

      const label = document.createElement("span");
      label.className = "finance-chart-label";
      label.textContent = shortMonthLabel;
      label.title = `${formatMoney(income)} in · ${formatMoney(expenses)} out · ${formatMoney(net)} net`;

      const tooltip = document.createElement("div");
      tooltip.className = "finance-chart-tooltip";
      tooltip.setAttribute("role", "tooltip");
      const tooltipMonth = document.createElement("strong");
      tooltipMonth.textContent = monthLabel;
      const tooltipIncome = document.createElement("span");
      tooltipIncome.textContent = `Income: ${formatMoney(income)} (${formatCount(row?.transactionCount || 0)} entries)`;
      const tooltipExpense = document.createElement("span");
      tooltipExpense.textContent = `Expenses: ${formatMoney(expenses)} (${formatCount(row?.expenseCount || 0)} entries)`;
      const tooltipNet = document.createElement("span");
      tooltipNet.textContent = `Net: ${formatMoney(net)}`;
      tooltip.append(tooltipMonth, tooltipIncome, tooltipExpense, tooltipNet);

      item.append(bars, label, tooltip);
      plot.appendChild(item);
    });

    chart.append(axis, plot);

    const legend = document.createElement("div");
    legend.className = "finance-chart-legend";
    const incomeLegend = document.createElement("span");
    incomeLegend.className = "income";
    incomeLegend.textContent = "Income";
    const expenseLegend = document.createElement("span");
    expenseLegend.className = "expense";
    expenseLegend.textContent = "Expenses";
    legend.append(incomeLegend, expenseLegend);

    shell.append(summary, chart, legend);
    el.financeMonthlyGraph.replaceChildren(shell);

    if (el.financeProjectionMeta) {
      const hasProjection = overview.projectionBasis === "current_month_pace";
      const basis = hasProjection
        ? `based on actual entries dated this month (${formatCount(overview.projectionDaysElapsed || 0)} of ${formatCount(
            overview.projectionDaysInMonth || 0
          )} days)`
        : "once this month has dated income or expense entries";
      el.financeProjectionMeta.textContent = hasProjection
        ? `Month projection: ${formatMoney(overview.projectedThisMonthAmount || 0)} income, ${formatMoney(
            overview.projectedThisMonthExpenses || 0
          )} expenses, ${formatMoney(overview.projectedThisMonthNet || 0)} net, ${basis}. Statement imports stay in the month printed on each row.`
        : `Month projection will appear ${basis}. Statement imports stay in the month printed on each row.`;
    }
  }

  function renderExpensePie(target, rows = [], options = {}) {
    if (!target) return;
    const data = (Array.isArray(rows) ? rows : [])
      .map((row) => ({
        category: String(row?.category || "Uncategorised").trim() || "Uncategorised",
        amount: Number(row?.amount ?? row?.actualAmount ?? 0),
        count: Number(row?.count ?? row?.expenseCount ?? 0),
      }))
      .filter((row) => row.amount > 0);

    if (!data.length) {
      const empty = document.createElement("div");
      empty.className = "empty-state finance-monthly-empty";
      empty.textContent = options.emptyText || "No expenses to chart yet.";
      target.replaceChildren(empty);
      return;
    }

    const colors = [
      "#0BA896",
      "#2563EB",
      "#F59E0B",
      "#EF4444",
      "#8B5CF6",
      "#14B8A6",
      "#F97316",
      "#22C55E",
      "#EC4899",
      "#64748B",
      "#A855F7",
      "#06B6D4",
      "#84CC16",
      "#D946EF",
      "#0F172A",
      "#B45309",
    ];
    const total = data.reduce((sum, row) => sum + row.amount, 0);
    let cursor = 0;
    const gradientStops = data.map((row, index) => {
      const start = cursor;
      const end = cursor + (row.amount / total) * 100;
      cursor = end;
      return `${colors[index % colors.length]} ${start.toFixed(2)}% ${end.toFixed(2)}%`;
    });

    const shell = document.createElement("div");
    shell.className = "expense-pie-shell";

    const chart = document.createElement("div");
    chart.className = "expense-pie-chart";
    chart.style.background = `conic-gradient(${gradientStops.join(", ")})`;
    const center = document.createElement("div");
    center.className = "expense-pie-center";
    const centerLabel = document.createElement("span");
    centerLabel.textContent = options.centerLabel || "Expenses";
    const centerValue = document.createElement("strong");
    centerValue.textContent = formatMoney(total);
    center.append(centerLabel, centerValue);
    chart.appendChild(center);

    const legend = document.createElement("div");
    legend.className = "expense-pie-legend";
    data.forEach((row, index) => {
      const item = document.createElement("div");
      item.className = "expense-pie-legend-item";
      const dot = document.createElement("span");
      dot.className = "expense-pie-dot";
      dot.style.backgroundColor = colors[index % colors.length];
      const copy = document.createElement("div");
      const name = document.createElement("strong");
      name.textContent = row.category;
      const meta = document.createElement("small");
      const pct = total > 0 ? Math.round((row.amount / total) * 100) : 0;
      meta.textContent = `${formatMoney(row.amount)} · ${formatCount(pct)}% · ${formatCount(row.count)} item${row.count === 1 ? "" : "s"}`;
      copy.append(name, meta);
      item.append(dot, copy);
      legend.appendChild(item);
    });

    shell.append(chart, legend);
    target.replaceChildren(shell);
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
      `Donation: ${formatMoney(recurringGiving?.donationAmount || pricing?.donationAmount || 0)} | Member paid: ${formatMoney(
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
    state.financeExpenseMeta = expenseData?.meta || { count: expenses.length, returned: expenses.length, limit: 250, offset: 0 };

    if (el.financeExpensesMeta) {
      if (expenseData?.unavailable) {
        el.financeExpensesMeta.textContent = expenseData?.error || "Expenses are unavailable right now.";
      } else {
        const count = Number(state.financeExpenseMeta.count || expenses.length || 0);
        const returned = Number(state.financeExpenseMeta.returned || expenses.length || 0);
        const pendingCount = expenses.filter((row) => String(row?.status || "").trim().toUpperCase() === "PENDING").length;
        const rejectedCount = expenses.filter((row) => String(row?.status || "").trim().toUpperCase() === "REJECTED").length;
        const approvalNote = [
          pendingCount ? `${formatCount(pendingCount)} pending` : "",
          rejectedCount ? `${formatCount(rejectedCount)} rejected` : "",
        ].filter(Boolean).join(" · ");
        el.financeExpensesMeta.textContent = count
          ? `Showing ${formatCount(returned)} of ${formatCount(count)} recorded${approvalNote ? ` · ${approvalNote}` : ""}. Only approved expenses affect final totals.`
          : "0 recorded";
      }
    }

    if (el.financeExpensesBody) {
      if (!expenses.length) {
        renderEmpty(
          el.financeExpensesBody,
          6,
          expenseData?.unavailable ? expenseData?.error || "Expenses are unavailable right now." : "No expenses recorded yet."
        );
      } else {
        renderRowsWithFragment(
          el.financeExpensesBody,
          expenses.map((row) => {
            const tr = document.createElement("tr");
            const expenseStatus = String(row?.status || "ACTIVE").trim().toUpperCase();
            if (expenseStatus === "PENDING") tr.classList.add("finance-expense-row-pending");
            if (expenseStatus === "REJECTED") tr.classList.add("finance-expense-row-rejected");
            if (expenseStatus === "VOIDED") tr.classList.add("finance-expense-row-voided");
            const payeeTd = document.createElement("td");
            const strong = document.createElement("strong");
            strong.textContent = row?.payee || row?.category || "Expense";
            const note = document.createElement("div");
            note.className = "table-note";
            note.textContent =
              [
                row?.category,
                row?.description,
                Number(row?.vatAmount || 0) > 0 ? `VAT: ${formatMoney(row.vatAmount)}` : "",
              ].filter(Boolean).join(" · ") || "Manual expense";
            const receiptNote = document.createElement("div");
            receiptNote.className = "table-note";
            const receiptCount = Number(row?.receiptCount || 0);
            receiptNote.textContent = receiptCount
              ? `${formatCount(receiptCount)} receipt${receiptCount === 1 ? "" : "s"} attached`
              : "Receipt missing";
            if (!receiptCount) receiptNote.classList.add("danger-text");
            payeeTd.append(strong, note, receiptNote);
            if (row?.rejectionReason) {
              const rejectionNote = document.createElement("div");
              rejectionNote.className = "table-note danger-text";
              rejectionNote.textContent = `Rejected: ${row.rejectionReason}`;
              payeeTd.appendChild(rejectionNote);
            }
            tr.appendChild(payeeTd);
            tr.appendChild(createTableCell(formatMoney(row?.amount || 0)));
            tr.appendChild(createTableCell(labelizeToken(row?.source || "MANUAL")));
            tr.appendChild(createTableCell(createExpenseStatusNode(row)));
            tr.appendChild(createTableCell(formatDateOnly(row?.expenseDate || row?.createdAt)));
            tr.appendChild(createExpenseActionsNode(row));
            return tr;
          })
        );
      }
    }
  }

  function renderPayrollWorkspace(data = {}) {
    const employees = Array.isArray(data.employees) ? data.employees : [];
    const runs = Array.isArray(data.runs) ? data.runs : [];
    const summary = data.summary || {};
    state.payroll = {
      employees,
      runs,
      summary,
      selectedRun: state.payroll?.selectedRun || null,
      memberOptions: state.payroll?.memberOptions || [],
      editingEmployeeId: state.payroll?.editingEmployeeId || "",
    };

    if (el.payrollActiveEmployees) el.payrollActiveEmployees.textContent = formatCount(summary.activeEmployees || 0);
    if (el.payrollGrossMonth) el.payrollGrossMonth.textContent = formatMoney(summary.grossThisMonth || 0);
    if (el.payrollNetMonth) el.payrollNetMonth.textContent = formatMoney(summary.netThisMonth || 0);
    if (el.payrollApprovedRuns) el.payrollApprovedRuns.textContent = formatCount(summary.approvedRuns || 0);

    if (el.payrollEmployeesMeta) {
      const active = employees.filter((row) => String(row.status || "").toUpperCase() === "ACTIVE").length;
      el.payrollEmployeesMeta.textContent = employees.length
        ? `${formatCount(active)} active of ${formatCount(employees.length)} employee record(s).`
        : "No payroll employees yet.";
    }
    if (el.payrollEmployeesBody) {
      if (!employees.length) {
        renderEmpty(el.payrollEmployeesBody, 6, "No payroll employees yet.");
      } else {
        renderRowsWithFragment(
          el.payrollEmployeesBody,
          employees.map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.fullName || "Employee"));
            tr.appendChild(createTableCell(row.roleTitle || row.payType || "-"));
            tr.appendChild(createTableCell(formatMoney(row.baseSalary || 0)));
            tr.appendChild(createTableCell(createPayrollStatusNode(row.status || "ACTIVE")));
            tr.appendChild(createTableCell([row.email, row.phone].filter(Boolean).join(" · ") || "-"));
            const actions = document.createElement("td");
            const editBtn = document.createElement("button");
            editBtn.className = "btn ghost";
            editBtn.type = "button";
            editBtn.dataset.payrollEmployeeAction = "edit";
            editBtn.dataset.employeeId = row.id;
            editBtn.textContent = "Edit";
            actions.appendChild(editBtn);
            tr.appendChild(actions);
            return tr;
          })
        );
      }
    }

    if (el.payrollRunsMeta) {
      el.payrollRunsMeta.textContent = runs.length
        ? `${formatCount(runs.length)} recent pay run(s). Marking paid posts an approved Payroll expense.`
        : "No pay runs yet.";
    }
    if (el.payrollRunsBody) {
      if (!runs.length) {
        renderEmpty(el.payrollRunsBody, 7, "No pay runs yet.");
      } else {
        renderRowsWithFragment(
          el.payrollRunsBody,
          runs.map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row.title || "Payroll run"));
            tr.appendChild(createTableCell(`${formatDateOnly(row.periodStart)} - ${formatDateOnly(row.periodEnd)} · pay ${formatDateOnly(row.payDate)} · PAYE ${formatMoney(row.payeTotal || 0)} · UIF ${formatMoney((row.employeeUifTotal || 0) + (row.employerUifTotal || 0))} · SDL ${formatMoney(row.sdlTotal || 0)}`));
            tr.appendChild(createTableCell(formatMoney(row.grossTotal || 0)));
            tr.appendChild(createTableCell(formatMoney(row.deductionTotal || 0)));
            tr.appendChild(createTableCell(formatMoney(row.netTotal || 0)));
            tr.appendChild(createTableCell(createPayrollStatusNode(row.status || "DRAFT")));
            tr.appendChild(createPayrollRunActionsNode(row));
            return tr;
          })
        );
      }
    }
  }

  function createPayrollStatusNode(status) {
    const text = String(status || "DRAFT").trim().toUpperCase();
    const node = document.createElement("span");
    node.className = "badge";
    if (text === "PAID" || text === "APPROVED") node.classList.add("success");
    else if (text === "DRAFT") node.classList.add("pending");
    else node.classList.add("inactive");
    node.textContent = labelizeToken(text);
    return node;
  }

  function createPayrollRunActionsNode(row) {
    const td = document.createElement("td");
    const status = String(row?.status || "DRAFT").toUpperCase();
    const viewBtn = document.createElement("button");
    viewBtn.className = "btn ghost";
    viewBtn.type = "button";
    viewBtn.dataset.payrollRunAction = "view";
    viewBtn.dataset.runId = row.id;
    viewBtn.textContent = "Payslips";
    td.appendChild(viewBtn);
    const bankBtn = document.createElement("button");
    bankBtn.className = "btn ghost";
    bankBtn.type = "button";
    bankBtn.dataset.payrollRunAction = "bank";
    bankBtn.dataset.runId = row.id;
    bankBtn.textContent = "Bank CSV";
    td.appendChild(bankBtn);
    if (status === "DRAFT") {
      const approveBtn = document.createElement("button");
      approveBtn.className = "btn primary";
      approveBtn.type = "button";
      approveBtn.dataset.payrollRunAction = "approve";
      approveBtn.dataset.runId = row.id;
      approveBtn.textContent = "Approve";
      td.appendChild(approveBtn);
    }
    if (status === "APPROVED") {
      const paidBtn = document.createElement("button");
      paidBtn.className = "btn primary";
      paidBtn.type = "button";
      paidBtn.dataset.payrollRunAction = "mark-paid";
      paidBtn.dataset.runId = row.id;
      paidBtn.textContent = "Mark paid";
      td.appendChild(paidBtn);
    }
    return td;
  }

  async function loadPayrollWorkspace() {
    if (!canUsePayrollWorkspace()) {
      renderPayrollLockedWorkspace();
      return;
    }
    setPayrollLockedState(false);
    if (el.payrollEmployeesBody) renderSkeletonRows(el.payrollEmployeesBody, 6, 3);
    if (el.payrollRunsBody) renderSkeletonRows(el.payrollRunsBody, 7, 3);
    const [data, memberOptionsData] = await Promise.all([
      apiRequest("/api/admin/payroll"),
      safeWorkspaceRequest(
        () => apiRequest("/api/admin/payroll/member-options"),
        { members: [], meta: { count: 0 } }
      ),
    ]);
    state.payroll.memberOptions = Array.isArray(memberOptionsData?.members) ? memberOptionsData.members : [];
    renderPayrollWorkspace(data || {});
    renderPayrollMemberOptions();
    ensurePayrollDefaults();
  }

  function setPayrollLockedState(locked) {
    el.payrollLockedCard?.classList.toggle("hidden", !locked);
    el.payrollWorkspaceContent?.classList.toggle("hidden", locked);
    if (el.refreshPayrollBtn) {
      el.refreshPayrollBtn.classList.toggle("hidden", locked);
      el.refreshPayrollBtn.disabled = locked;
    }
  }

  function renderPayrollLockedWorkspace() {
    setPayrollLockedState(true);
    state.payroll = {
      employees: [],
      runs: [],
      summary: {},
      selectedRun: null,
      memberOptions: [],
      editingEmployeeId: "",
    };
  }

  function renderPayrollMemberOptions() {
    if (!el.payrollEmployeeMemberSelect) return;
    const selected = el.payrollEmployeeMemberSelect.value || "";
    el.payrollEmployeeMemberSelect.innerHTML = "";
    const manual = document.createElement("option");
    manual.value = "";
    manual.textContent = "Type manually";
    el.payrollEmployeeMemberSelect.appendChild(manual);
    (state.payroll.memberOptions || []).forEach((member) => {
      const option = document.createElement("option");
      const memberPk = String(member.id || member.memberPk || "").trim();
      if (!memberPk) return;
      const roleLabel = member.volunteerRoles || labelizeToken(member.role || "member", "Member");
      option.value = memberPk;
      option.textContent = `${member.fullName || "Unnamed member"}${roleLabel ? ` - ${roleLabel}` : ""}`;
      el.payrollEmployeeMemberSelect.appendChild(option);
    });
    if (selected && Array.from(el.payrollEmployeeMemberSelect.options).some((option) => option.value === selected)) {
      el.payrollEmployeeMemberSelect.value = selected;
    }
  }

  function selectedPayrollMemberOption() {
    const memberPk = String(el.payrollEmployeeMemberSelect?.value || "").trim();
    if (!memberPk) return null;
    return (state.payroll.memberOptions || []).find((member) => String(member.id || member.memberPk || "") === memberPk) || null;
  }

  function payrollEmployeeForMember(memberPk) {
    const id = String(memberPk || "").trim();
    if (!id) return null;
    return (state.payroll.employees || []).find((employee) => String(employee.memberId || "") === id) || null;
  }

  function setPayrollEmployeeEditing(employeeId) {
    state.payroll.editingEmployeeId = String(employeeId || "").trim();
    if (el.savePayrollEmployeeBtn) {
      el.savePayrollEmployeeBtn.textContent = state.payroll.editingEmployeeId ? "Update employee" : "Save employee";
    }
  }

  function fillPayrollEmployeeFormFromEmployee(employee) {
    if (!employee) return;
    if (el.payrollEmployeeNameInput) el.payrollEmployeeNameInput.value = employee.fullName || "";
    if (el.payrollEmployeeRoleInput) el.payrollEmployeeRoleInput.value = employee.roleTitle || "";
    if (el.payrollEmployeeSalaryInput) el.payrollEmployeeSalaryInput.value = Number(employee.baseSalary || 0) || "";
    if (el.payrollEmployeePayTypeSelect) el.payrollEmployeePayTypeSelect.value = employee.payType || "MONTHLY";
    if (el.payrollEmployeeIdNumberInput) el.payrollEmployeeIdNumberInput.value = employee.idNumber || "";
    if (el.payrollEmployeeDobInput) el.payrollEmployeeDobInput.value = employee.dateOfBirth ? String(employee.dateOfBirth).slice(0, 10) : "";
    if (el.payrollEmployeeTaxNumberInput) el.payrollEmployeeTaxNumberInput.value = employee.taxNumber || "";
    if (el.payrollEmployeeUifNumberInput) el.payrollEmployeeUifNumberInput.value = employee.uifNumber || "";
    if (el.payrollEmployeeMedicalDependantsInput) el.payrollEmployeeMedicalDependantsInput.value = Number(employee.medicalDependants || 0);
    if (el.payrollEmployeeRetirementInput) el.payrollEmployeeRetirementInput.value = Number(employee.retirementEmployee || 0);
    if (el.payrollEmployeeEmailInput) el.payrollEmployeeEmailInput.value = employee.email || "";
    if (el.payrollEmployeePhoneInput) el.payrollEmployeePhoneInput.value = employee.phone || "";
    if (el.payrollEmployeeBankNameInput) el.payrollEmployeeBankNameInput.value = employee.bankName || "";
    if (el.payrollEmployeeBankHolderInput) el.payrollEmployeeBankHolderInput.value = employee.bankAccountHolder || employee.fullName || "";
    if (el.payrollEmployeeBankAccountInput) el.payrollEmployeeBankAccountInput.value = employee.bankAccountNumber || "";
    if (el.payrollEmployeeBankBranchInput) el.payrollEmployeeBankBranchInput.value = employee.bankBranchCode || "";
    if (el.payrollEmployeePayeExemptInput) el.payrollEmployeePayeExemptInput.checked = employee.payeExempt === true;
    if (el.payrollEmployeeUifExemptInput) el.payrollEmployeeUifExemptInput.checked = employee.uifExempt === true;
    if (el.payrollEmployeeSdlExemptInput) el.payrollEmployeeSdlExemptInput.checked = employee.sdlExempt === true;
  }

  function applyPayrollMemberOption() {
    const member = selectedPayrollMemberOption();
    if (!member) {
      setPayrollEmployeeEditing("");
      return;
    }
    const existingEmployee = payrollEmployeeForMember(member.id || member.memberPk);
    if (existingEmployee) {
      fillPayrollEmployeeFormFromEmployee(existingEmployee);
      setPayrollEmployeeEditing(existingEmployee.id);
      return;
    }
    setPayrollEmployeeEditing("");
    if (el.payrollEmployeeNameInput) el.payrollEmployeeNameInput.value = member.fullName || "";
    if (el.payrollEmployeeRoleInput) {
      el.payrollEmployeeRoleInput.value = member.volunteerRoles || labelizeToken(member.role || "", "");
    }
    if (el.payrollEmployeeEmailInput) el.payrollEmployeeEmailInput.value = member.email || "";
    if (el.payrollEmployeePhoneInput) el.payrollEmployeePhoneInput.value = member.phone || "";
    if (el.payrollEmployeeDobInput && member.dateOfBirth) {
      el.payrollEmployeeDobInput.value = String(member.dateOfBirth).slice(0, 10);
    }
    if (el.payrollEmployeeBankHolderInput && !el.payrollEmployeeBankHolderInput.value) {
      el.payrollEmployeeBankHolderInput.value = member.fullName || "";
    }
  }

  function payrollEmployeePayload(fullName, baseSalary) {
    return {
      fullName,
      memberId: el.payrollEmployeeMemberSelect?.value || "",
      roleTitle: el.payrollEmployeeRoleInput?.value || "",
      baseSalary,
      payType: el.payrollEmployeePayTypeSelect?.value || "MONTHLY",
      idNumber: el.payrollEmployeeIdNumberInput?.value || "",
      dateOfBirth: el.payrollEmployeeDobInput?.value || "",
      taxNumber: el.payrollEmployeeTaxNumberInput?.value || "",
      uifNumber: el.payrollEmployeeUifNumberInput?.value || "",
      medicalDependants: Number(el.payrollEmployeeMedicalDependantsInput?.value || 0),
      retirementEmployee: Number(el.payrollEmployeeRetirementInput?.value || 0),
      email: el.payrollEmployeeEmailInput?.value || "",
      phone: el.payrollEmployeePhoneInput?.value || "",
      bankName: el.payrollEmployeeBankNameInput?.value || "",
      bankAccountHolder: el.payrollEmployeeBankHolderInput?.value || "",
      bankAccountNumber: el.payrollEmployeeBankAccountInput?.value || "",
      bankBranchCode: el.payrollEmployeeBankBranchInput?.value || "",
      payeExempt: el.payrollEmployeePayeExemptInput?.checked === true,
      uifExempt: el.payrollEmployeeUifExemptInput?.checked === true,
      sdlExempt: el.payrollEmployeeSdlExemptInput?.checked === true,
    };
  }

  function ensurePayrollDefaults() {
    const today = isoTodayLocal();
    const monthStart = isoStartOfMonthLocal();
    if (el.payrollPeriodStartInput && !el.payrollPeriodStartInput.value) el.payrollPeriodStartInput.value = monthStart;
    if (el.payrollPeriodEndInput && !el.payrollPeriodEndInput.value) el.payrollPeriodEndInput.value = today;
    if (el.payrollPayDateInput && !el.payrollPayDateInput.value) el.payrollPayDateInput.value = today;
    if (el.payrollRunTitleInput && !el.payrollRunTitleInput.value) {
      const label = today.slice(0, 7);
      el.payrollRunTitleInput.value = `${label} payroll`;
    }
  }

  function deriveDateOfBirthFromSouthAfricanId(idNumber) {
    const digits = String(idNumber || "").replace(/\D/g, "");
    if (digits.length < 6) return "";
    const yy = Number(digits.slice(0, 2));
    const mm = Number(digits.slice(2, 4));
    const dd = Number(digits.slice(4, 6));
    if (!Number.isInteger(yy) || !Number.isInteger(mm) || !Number.isInteger(dd)) return "";
    const currentYear = new Date().getFullYear();
    const currentCentury = Math.floor(currentYear / 100) * 100;
    const currentYearSuffix = currentYear % 100;
    const fullYear = (yy <= currentYearSuffix ? currentCentury : currentCentury - 100) + yy;
    const date = new Date(Date.UTC(fullYear, mm - 1, dd));
    if (
      date.getUTCFullYear() !== fullYear ||
      date.getUTCMonth() !== mm - 1 ||
      date.getUTCDate() !== dd
    ) {
      return "";
    }
    return `${String(fullYear).padStart(4, "0")}-${String(mm).padStart(2, "0")}-${String(dd).padStart(2, "0")}`;
  }

  function syncPayrollEmployeeDobFromIdNumber() {
    const dob = deriveDateOfBirthFromSouthAfricanId(el.payrollEmployeeIdNumberInput?.value || "");
    if (dob && el.payrollEmployeeDobInput) el.payrollEmployeeDobInput.value = dob;
    return dob;
  }

  async function submitPayrollEmployee(event) {
    event?.preventDefault?.();
    syncPayrollEmployeeDobFromIdNumber();
    const fullName = String(el.payrollEmployeeNameInput?.value || "").trim();
    const baseSalary = Number(el.payrollEmployeeSalaryInput?.value || 0);
    if (!fullName) return toast("Add the employee name.", "error");
    if (!Number.isFinite(baseSalary) || baseSalary < 0) return toast("Enter a valid salary.", "error");
    setBusy(el.savePayrollEmployeeBtn, true, "Saving...", state.payroll.editingEmployeeId ? "Update employee" : "Save employee");
    try {
      const editingEmployeeId = String(state.payroll.editingEmployeeId || "").trim();
      await apiRequest(editingEmployeeId ? `/api/admin/payroll/employees/${encodeURIComponent(editingEmployeeId)}` : "/api/admin/payroll/employees", {
        method: editingEmployeeId ? "PATCH" : "POST",
        body: payrollEmployeePayload(fullName, baseSalary),
      });
      el.payrollEmployeeForm?.reset();
      setPayrollEmployeeEditing("");
      toast(editingEmployeeId ? "Payroll employee updated for future pay runs." : "Payroll employee saved for future pay runs.", "success");
      await loadPayrollWorkspace();
    } finally {
      setBusy(el.savePayrollEmployeeBtn, false, "Saving...", state.payroll.editingEmployeeId ? "Update employee" : "Save employee");
    }
  }

  async function submitPayrollRun(event) {
    event?.preventDefault?.();
    ensurePayrollDefaults();
    setBusy(el.createPayrollRunBtn, true, "Creating...", "Create draft run");
    try {
      await apiRequest("/api/admin/payroll/runs", {
        method: "POST",
        body: {
          title: el.payrollRunTitleInput?.value || "",
          periodStart: el.payrollPeriodStartInput?.value || "",
          periodEnd: el.payrollPeriodEndInput?.value || "",
          payDate: el.payrollPayDateInput?.value || "",
          notes: el.payrollRunNotesInput?.value || "",
          sdlEnabled: el.payrollSdlEnabledInput?.checked === true,
        },
      });
      toast("Draft pay run created.", "success");
      await loadPayrollWorkspace();
    } finally {
      setBusy(el.createPayrollRunBtn, false, "Creating...", "Create draft run");
    }
  }

  async function editPayrollEmployee(employeeId) {
    const row = state.payroll.employees.find((item) => String(item.id || "") === String(employeeId || ""));
    if (!row) return;
    const fullName = await promptAction({ title: "Edit employee", body: "Update the employee name.", label: "Name", value: row.fullName || "", okLabel: "Next" });
    if (fullName === null) return;
    const roleTitle = await promptAction({ title: "Role", body: "Update their role or leave blank.", label: "Role", value: row.roleTitle || "", okLabel: "Next" });
    if (roleTitle === null) return;
    const salaryRaw = await promptAction({ title: "Salary", body: "Update the salary or stipend amount.", label: "Amount", value: String(Number(row.baseSalary || 0)), inputType: "number", okLabel: "Next" });
    if (salaryRaw === null) return;
    const status = await promptAction({ title: "Status", body: "Use ACTIVE or INACTIVE.", label: "Status", value: row.status || "ACTIVE", okLabel: "Save" });
    if (status === null) return;
    await apiRequest(`/api/admin/payroll/employees/${encodeURIComponent(row.id)}`, {
      method: "PATCH",
      body: {
        fullName,
        roleTitle,
        baseSalary: Number(salaryRaw || 0),
        payType: row.payType || "MONTHLY",
        idNumber: row.idNumber || "",
        dateOfBirth: row.dateOfBirth || "",
        taxNumber: row.taxNumber || "",
        uifNumber: row.uifNumber || "",
        medicalDependants: Number(row.medicalDependants || 0),
        retirementEmployee: Number(row.retirementEmployee || 0),
        email: row.email || "",
        phone: row.phone || "",
        bankName: row.bankName || "",
        bankAccountHolder: row.bankAccountHolder || "",
        bankAccountNumber: row.bankAccountNumber || "",
        bankBranchCode: row.bankBranchCode || "",
        bankAccountType: row.bankAccountType || "CURRENT",
        payeExempt: row.payeExempt === true,
        uifExempt: row.uifExempt === true,
        sdlExempt: row.sdlExempt === true,
        status,
      },
    });
    toast("Payroll employee updated.", "success");
    await loadPayrollWorkspace();
  }

  async function onPayrollEmployeeAction(event) {
    const button = event.target?.closest?.("[data-payroll-employee-action]");
    if (!button) return;
    const action = button.dataset.payrollEmployeeAction;
    const employeeId = button.dataset.employeeId;
    if (action === "edit") await editPayrollEmployee(employeeId);
  }

  async function onPayrollRunAction(event) {
    const button = event.target?.closest?.("[data-payroll-run-action]");
    if (!button) return;
    const action = button.dataset.payrollRunAction;
    const runId = button.dataset.runId;
    if (!runId) return;
    if (action === "view") {
      await showPayrollPayslips(runId);
      return;
    }
    if (action === "bank") {
      window.open(`/api/admin/payroll/runs/${encodeURIComponent(runId)}/bank-batch.csv`, "_blank", "noopener");
      return;
    }
    if (action === "approve") {
      const ok = await confirmAction({ title: "Approve payroll", body: "Approve this pay run? It can then be marked paid.", okLabel: "Approve" });
      if (!ok) return;
      await apiRequest(`/api/admin/payroll/runs/${encodeURIComponent(runId)}/approve`, { method: "PATCH", body: {} });
      toast("Payroll run approved.", "success");
      await loadPayrollWorkspace();
      return;
    }
    if (action === "mark-paid") {
      const ok = await confirmAction({
        title: "Mark payroll paid",
        body: "This will post an approved Payroll expense into finance totals.",
        okLabel: "Mark paid",
      });
      if (!ok) return;
      await apiRequest(`/api/admin/payroll/runs/${encodeURIComponent(runId)}/mark-paid`, { method: "PATCH", body: {} });
      toast("Payroll marked paid and posted to expenses.", "success");
      await Promise.all([loadPayrollWorkspace(), loadFinanceWorkspace().catch(() => null)]);
    }
  }

  async function showPayrollPayslips(runId) {
    const data = await apiRequest(`/api/admin/payroll/runs/${encodeURIComponent(runId)}`);
    const run = data?.run || null;
    if (!run || !Array.isArray(run.items) || !run.items.length) {
      toast("No payslips in this pay run.", "info");
      return;
    }
    const lines = run.items.map((item, index) => `${index + 1}. ${item.employeeName} - ${formatMoney(item.netPay)}`).join("\n");
    const choice = await promptAction({
      title: "Open payslip",
      body: `Type the number to open a printable payslip.\n\n${lines}`,
      label: "Payslip number",
      placeholder: "1",
      inputType: "number",
      okLabel: "Open",
    });
    if (choice === null) return;
    const idx = Math.max(0, Number(choice || 1) - 1);
    const item = run.items[idx] || run.items[0];
    const url = `/api/admin/payroll/runs/${encodeURIComponent(run.id)}/payslips/${encodeURIComponent(item.id)}/print`;
    window.open(url, "_blank", "noopener");
  }

  async function generatePayrollEmp201() {
    const month = await promptAction({
      title: "Generate EMP201",
      body: "Enter the payroll month to total PAYE, UIF, and SDL from paid payroll runs.",
      label: "Month",
      placeholder: "2026-05",
      value: isoTodayLocal().slice(0, 7),
      okLabel: "Generate",
    });
    if (month === null) return;
    const data = await apiRequest("/api/admin/payroll/emp201", {
      method: "POST",
      body: { month: `${String(month).slice(0, 7)}-01` },
    });
    const emp201 = data?.emp201 || {};
    toast(`EMP201 ready: ${formatMoney(emp201.total_due || emp201.totalDue || 0)} due.`, "success");
    if (emp201.id) window.open(`/api/admin/payroll/emp201/${encodeURIComponent(emp201.id)}/export.csv`, "_blank", "noopener");
  }

  async function generatePayrollTaxCertificates() {
    const year = await promptAction({
      title: "Generate tax certificates",
      body: "Enter the SARS tax year to build IRP5/IT3(a) certificate drafts from paid payroll runs.",
      label: "Tax year",
      placeholder: "2027",
      value: "2027",
      inputType: "number",
      okLabel: "Generate",
    });
    if (year === null) return;
    const data = await apiRequest("/api/admin/payroll/tax-certificates/generate", {
      method: "POST",
      body: { taxYear: Number(year || 2027) },
    });
    const certificates = Array.isArray(data?.certificates) ? data.certificates : [];
    toast(`${formatCount(data?.count || certificates.length)} certificate(s) generated.`, "success");
    window.open(`/api/admin/payroll/tax-certificates/export.csv?taxYear=${encodeURIComponent(Number(year || 2027))}`, "_blank", "noopener");
    if (certificates[0]?.id) window.open(`/api/admin/payroll/tax-certificates/${encodeURIComponent(certificates[0].id)}/print`, "_blank", "noopener");
  }

  function createExpenseStatusNode(row) {
    const status = String(row?.status || "ACTIVE").trim().toUpperCase();
    const node = document.createElement("span");
    node.className = "finance-expense-status";
    if (status === "PENDING") node.classList.add("pending");
    if (status === "APPROVED" || status === "ACTIVE") node.classList.add("approved");
    if (status === "REJECTED") node.classList.add("rejected");
    if (status === "VOIDED") node.classList.add("voided");
    node.textContent = status === "ACTIVE" ? "Approved" : labelizeToken(status || "PENDING");
    return node;
  }

  function createExpenseActionsNode(row) {
    const td = document.createElement("td");
    const status = String(row?.status || "ACTIVE").trim().toUpperCase();
    if (!row?.id || status === "VOIDED") {
      const note = document.createElement("span");
      note.className = "table-note";
      note.textContent = status === "VOIDED" ? "Voided" : "-";
      td.appendChild(note);
      return td;
    }

    const wrap = document.createElement("div");
    wrap.className = "actions-cell";
    if (status === "PENDING" || status === "REJECTED") {
      const approveBtn = document.createElement("button");
      approveBtn.className = "btn primary";
      approveBtn.type = "button";
      approveBtn.dataset.financeExpenseAction = "approve";
      approveBtn.dataset.id = String(row.id);
      approveBtn.textContent = "Approve";
      wrap.appendChild(approveBtn);
    }
    if (status === "PENDING" || status === "APPROVED" || status === "ACTIVE") {
      const rejectBtn = document.createElement("button");
      rejectBtn.className = "btn ghost";
      rejectBtn.type = "button";
      rejectBtn.dataset.financeExpenseAction = "reject";
      rejectBtn.dataset.id = String(row.id);
      rejectBtn.textContent = "Reject";
      wrap.appendChild(rejectBtn);
    }
    const editBtn = document.createElement("button");
    editBtn.className = "btn ghost";
    editBtn.type = "button";
    editBtn.dataset.financeExpenseAction = "edit";
    editBtn.dataset.id = String(row.id);
    editBtn.textContent = "Edit";
    const voidBtn = document.createElement("button");
    voidBtn.className = "btn danger";
    voidBtn.type = "button";
    voidBtn.dataset.financeExpenseAction = "void";
    voidBtn.dataset.id = String(row.id);
    voidBtn.textContent = "Void";
    const receiptCount = Number(row?.receiptCount || 0);
    const receiptBtn = document.createElement("button");
    receiptBtn.className = "btn ghost";
    receiptBtn.type = "button";
    receiptBtn.dataset.financeExpenseAction = "receipt";
    receiptBtn.dataset.id = String(row.id);
    receiptBtn.textContent = "Attach receipt";
    wrap.append(editBtn, receiptBtn);
    if (receiptCount > 0 && row?.latestReceiptId) {
      const openBtn = document.createElement("button");
      openBtn.className = "btn ghost";
      openBtn.type = "button";
      openBtn.dataset.financeExpenseAction = "open-receipt";
      openBtn.dataset.id = String(row.id);
      openBtn.dataset.receiptId = String(row.latestReceiptId);
      openBtn.textContent = "Open receipt";
      wrap.appendChild(openBtn);
    }
    wrap.appendChild(voidBtn);
    td.appendChild(wrap);
    return td;
  }

  function renderFinanceCashGivings(cashData) {
    const rows = Array.isArray(cashData?.cashGivings) ? cashData.cashGivings : [];
    state.financeCashRows = rows;
    state.financeCashMeta = cashData?.meta || { count: rows.length, returned: rows.length, limit: 20, offset: 0 };

    if (el.financeCashMeta) {
      if (cashData?.unavailable) {
        el.financeCashMeta.textContent = cashData?.error || "Cash verification is unavailable.";
      } else {
        const count = Number(state.financeCashMeta.count || rows.length || 0);
        el.financeCashMeta.textContent = count ? `${formatCount(count)} pending` : "0 pending";
      }
    }
    const pendingCount = cashData?.unavailable ? 0 : Number(state.financeCashMeta.count || rows.length || 0);
    if (el.confirmAllCashGivingsBtn) {
      el.confirmAllCashGivingsBtn.disabled = pendingCount <= 0;
    }
    if (el.rejectAllCashGivingsBtn) {
      el.rejectAllCashGivingsBtn.disabled = pendingCount <= 0;
    }

    if (el.financeCashBody) {
      if (!rows.length) {
        renderEmpty(
          el.financeCashBody,
          6,
          cashData?.unavailable ? cashData?.error || "Cash verification is unavailable." : "No pending cash records."
        );
      } else {
        renderRowsWithFragment(
          el.financeCashBody,
          rows.map((row) => {
            const tr = document.createElement("tr");
            const donorTd = document.createElement("td");
            const donorName = row?.payerName || row?.payerPhone || row?.payerEmail || "Cash donor";
            const strong = document.createElement("strong");
            strong.textContent = donorName;
            const note = document.createElement("div");
            note.className = "table-note";
            note.textContent = row?.reference || row?.payerType || "Cash record";
            donorTd.append(strong, note);
            tr.appendChild(donorTd);
            const fundTd = document.createElement("td");
            fundTd.append(document.createTextNode(row?.fundName || "Fund"));
            const fundNote = document.createElement("div");
            fundNote.className = "table-note";
            fundNote.textContent = row?.fundCode || "-";
            fundTd.appendChild(fundNote);
            tr.appendChild(fundTd);
            tr.appendChild(createTableCell(formatMoney(row?.amount || 0)));
            const statusTd = document.createElement("td");
            const status = String(row?.status || "RECORDED").trim().toUpperCase();
            statusTd.appendChild(createBadgeNode(statusBadgeClass(status), status));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(row?.serviceDate ? formatDateOnly(row.serviceDate) : formatDate(row?.createdAt)));
            const actionsTd = document.createElement("td");
            const wrap = document.createElement("div");
            wrap.className = "actions-cell";
            const confirmBtn = document.createElement("button");
            confirmBtn.className = "btn primary";
            confirmBtn.type = "button";
            confirmBtn.dataset.action = "cash-confirm";
            confirmBtn.dataset.id = String(row?.paymentIntentId || "");
            confirmBtn.textContent = "Confirm";
            const rejectBtn = document.createElement("button");
            rejectBtn.className = "btn danger";
            rejectBtn.type = "button";
            rejectBtn.dataset.action = "cash-reject";
            rejectBtn.dataset.id = String(row?.paymentIntentId || "");
            rejectBtn.textContent = "Reject";
            wrap.append(confirmBtn, rejectBtn);
            actionsTd.appendChild(wrap);
            tr.appendChild(actionsTd);
            return tr;
          })
        );
      }
    }
  }

  function renderFinanceCashDeposits(depositData) {
    const rows = Array.isArray(depositData?.deposits) ? depositData.deposits : [];
    state.financeCashDepositRows = rows;
    state.financeCashDepositMeta = depositData?.meta || { count: rows.length, returned: rows.length, limit: 12, offset: 0 };

    if (el.financeCashDepositsMeta) {
      if (depositData?.unavailable) {
        el.financeCashDepositsMeta.textContent = depositData?.error || "Cash deposits are unavailable.";
      } else {
        const count = Number(state.financeCashDepositMeta.count || rows.length || 0);
        el.financeCashDepositsMeta.textContent = count ? `${formatCount(count)} deposits` : "0 deposits";
      }
    }

    if (!el.financeCashDepositsBody) return;
    if (!rows.length) {
      renderEmpty(
        el.financeCashDepositsBody,
        6,
        depositData?.unavailable ? depositData?.error || "Cash deposit reconciliation is unavailable." : "No cash deposits recorded yet."
      );
      return;
    }

    renderRowsWithFragment(
      el.financeCashDepositsBody,
      rows.map((row) => {
        const tr = document.createElement("tr");
        const depositTd = document.createElement("td");
        const strong = document.createElement("strong");
        strong.textContent = formatMoney(row?.amount || 0);
        const note = document.createElement("div");
        note.className = "table-note";
        const coverageLabel =
          row?.coverageStart || row?.coverageEnd
            ? `Giving ${row?.coverageStart ? formatDateOnly(row.coverageStart) : "start"} to ${row?.coverageEnd ? formatDateOnly(row.coverageEnd) : "deposit"}`
            : "";
        note.textContent = [
          formatDateOnly(row?.depositDate),
          coverageLabel,
          row?.bankReference || "",
          row?.sourceAccountName || "",
        ].filter(Boolean).join(" · ") || "Bank deposit";
        depositTd.append(strong, note);
        tr.appendChild(depositTd);
        tr.appendChild(createTableCell(formatMoney(row?.matchedCashAmount || 0)));
        tr.appendChild(createTableCell(formatMoney(row?.allocationAmount || 0)));
        const diff = Number(row?.differenceAmount || 0);
        const diffTd = document.createElement("td");
        diffTd.append(document.createTextNode(formatMoney(Math.abs(diff))));
        const diffNote = document.createElement("div");
        diffNote.className = "table-note";
        diffNote.textContent = Math.abs(diff) < 0.005 ? "Balanced" : diff > 0 ? "Still unallocated" : "Variance / short deposit";
        diffTd.appendChild(diffNote);
        tr.appendChild(diffTd);
        const status = String(row?.status || "DRAFT").trim().toUpperCase();
        const statusTd = document.createElement("td");
        statusTd.appendChild(createBadgeNode(status === "RECONCILED" ? "success" : status === "VOID" ? "danger" : "warning", status));
        tr.appendChild(statusTd);
        const actionsTd = document.createElement("td");
        const wrap = document.createElement("div");
        wrap.className = "actions-cell";
        const addBtn = document.createElement("button");
        addBtn.className = "btn ghost";
        addBtn.type = "button";
        addBtn.dataset.cashDepositAction = "allocate";
        addBtn.dataset.id = String(row?.id || "");
        addBtn.textContent = "Add split";
        addBtn.disabled = status === "RECONCILED" || status === "VOID";
        const reconcileBtn = document.createElement("button");
        reconcileBtn.className = "btn primary";
        reconcileBtn.type = "button";
        reconcileBtn.dataset.cashDepositAction = "reconcile";
        reconcileBtn.dataset.id = String(row?.id || "");
        reconcileBtn.textContent = "Reconcile";
        reconcileBtn.disabled = status === "RECONCILED" || Math.abs(diff) >= 0.005;
        wrap.append(addBtn, reconcileBtn);
        actionsTd.appendChild(wrap);
        tr.appendChild(actionsTd);
        return tr;
      })
    );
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

  function renderFinancePledges(pledgeData) {
    const rows = Array.isArray(pledgeData?.pledges) ? pledgeData.pledges : [];
    const summary = pledgeData?.summary || { active: 0, pledged: 0, received: 0, remaining: 0 };
    state.financePledgeRows = rows;
    state.financePledgeMeta = pledgeData?.meta || { count: rows.length, returned: rows.length, limit: 20, offset: 0 };
    state.financePledgeSummary = summary;

    if (el.financePledgesMeta) {
      if (pledgeData?.unavailable) {
        el.financePledgesMeta.textContent = pledgeData?.error || "Pledge tracking is unavailable.";
      } else if (Number(summary.active || 0) > 0) {
        el.financePledgesMeta.textContent = `${formatCount(summary.active)} active · ${formatMoney(summary.remaining || 0)} remaining`;
      } else {
        el.financePledgesMeta.textContent = rows.length ? `${formatCount(rows.length)} pledge(s) loaded` : "No pledges yet.";
      }
    }

    if (!el.financePledgesBody) return;
    if (!rows.length) {
      renderEmpty(
        el.financePledgesBody,
        7,
        pledgeData?.unavailable ? pledgeData?.error || "Pledge tracking is unavailable." : "No pledge commitments recorded yet."
      );
      return;
    }

    renderRowsWithFragment(
      el.financePledgesBody,
      rows.map((row) => {
        const tr = document.createElement("tr");
        const status = String(row?.status || "ACTIVE").trim().toUpperCase();
        const donorTd = document.createElement("td");
        const strong = document.createElement("strong");
        strong.textContent = row?.donorName || row?.donorEmail || row?.donorPhone || "Donor";
        const note = document.createElement("div");
        note.className = "table-note";
        note.textContent = [row?.donorEmail, row?.donorPhone].filter(Boolean).join(" · ") || row?.notes || "Pledge";
        donorTd.append(strong, note);
        tr.appendChild(donorTd);

        const fundTd = document.createElement("td");
        fundTd.append(document.createTextNode(row?.fundName || "Fund"));
        const fundNote = document.createElement("div");
        fundNote.className = "table-note";
        fundNote.textContent = row?.fundCode || "-";
        fundTd.appendChild(fundNote);
        tr.appendChild(fundTd);

        tr.appendChild(createTableCell(formatMoney(row?.pledgedAmount || 0)));
        const receivedTd = createTableCell(formatMoney(row?.receivedAmount || 0));
        const remaining = Number(row?.remainingAmount || 0);
        const receivedNote = document.createElement("div");
        receivedNote.className = "table-note";
        receivedNote.textContent = remaining > 0 ? `${formatMoney(remaining)} left` : "Complete";
        receivedTd.appendChild(receivedNote);
        tr.appendChild(receivedTd);
        tr.appendChild(createTableCell(row?.targetDate ? formatDateOnly(row.targetDate) : "Open"));
        const statusTd = document.createElement("td");
        statusTd.appendChild(createBadgeNode(statusBadgeClass(status), status));
        tr.appendChild(statusTd);

        const actionsTd = document.createElement("td");
        actionsTd.className = "member-actions-cell";
        const wrap = document.createElement("div");
        wrap.className = "actions-cell";
        if (status === "ACTIVE") {
          const fulfilBtn = document.createElement("button");
          fulfilBtn.className = "btn ghost";
          fulfilBtn.type = "button";
          fulfilBtn.dataset.financePledgeAction = "fulfill";
          fulfilBtn.dataset.id = String(row?.id || "");
          fulfilBtn.textContent = "Fulfil";
          const cancelBtn = document.createElement("button");
          cancelBtn.className = "btn danger";
          cancelBtn.type = "button";
          cancelBtn.dataset.financePledgeAction = "cancel";
          cancelBtn.dataset.id = String(row?.id || "");
          cancelBtn.textContent = "Cancel";
          wrap.append(fulfilBtn, cancelBtn);
        } else {
          const noAction = document.createElement("span");
          noAction.className = "table-note";
          noAction.textContent = "Locked";
          wrap.appendChild(noAction);
        }
        actionsTd.appendChild(wrap);
        tr.appendChild(actionsTd);
        return tr;
      })
    );
  }

  function renderFinanceSection18a(sectionData) {
    const rows = Array.isArray(sectionData?.donors) ? sectionData.donors : [];
    const summary = sectionData?.summary || { donorCount: 0, totalAmount: 0, issuedCount: 0, unissuedCount: 0 };
    state.financeSection18aRows = rows;
    state.financeSection18aData = sectionData || null;
    if (el.financeSection18aTaxYearInput) {
      el.financeSection18aTaxYearInput.value = String(sectionData?.taxYear || state.financeSection18aTaxYear || "");
    }

    if (el.financeSection18aMeta) {
      if (sectionData?.unavailable) {
        el.financeSection18aMeta.textContent = sectionData?.error || "Section 18A certificates are unavailable.";
      } else if (sectionData?.enabled === false) {
        el.financeSection18aMeta.textContent = "Enable Section 18A in Setup first.";
      } else {
        el.financeSection18aMeta.textContent = `${sectionData?.taxYear || state.financeSection18aTaxYear} · ${formatCount(summary.issuedCount)} issued · ${formatCount(summary.unissuedCount)} pending`;
      }
    }

    if (!el.financeSection18aBody) return;
    if (!rows.length) {
      const emptyMessage = sectionData?.unavailable
        ? sectionData?.error || "Section 18A certificates are unavailable."
        : sectionData?.enabled === false
          ? "Section 18A is not enabled for this church yet."
          : "No eligible donor giving found for this tax year.";
      renderEmpty(el.financeSection18aBody, 5, emptyMessage);
      return;
    }

    renderRowsWithFragment(
      el.financeSection18aBody,
      rows.map((row) => {
        const tr = document.createElement("tr");

        const donorTd = document.createElement("td");
        const donorName = document.createElement("strong");
        donorName.textContent = row?.donorName || row?.donorEmail || row?.donorPhone || "Donor";
        const donorMeta = document.createElement("div");
        donorMeta.className = "table-note";
        donorMeta.textContent = [row?.donorEmail, row?.donorPhone].filter(Boolean).join(" · ") || row?.donorKey || "Eligible donor";
        donorTd.append(donorName, donorMeta);
        tr.appendChild(donorTd);

        tr.appendChild(createTableCell(formatMoney(row?.totalAmount || 0)));

        const giftsTd = createTableCell(formatCount(row?.givingCount || 0));
        const giftsNote = document.createElement("div");
        giftsNote.className = "table-note";
        giftsNote.textContent = row?.lastGivenAt ? `Last ${formatDateOnly(row.lastGivenAt)}` : "No date";
        giftsTd.appendChild(giftsNote);
        tr.appendChild(giftsTd);

        const certTd = document.createElement("td");
        const hasCertificate = !!row?.certificateId;
        const certStatus = String(row?.certificateStatus || "").toUpperCase();
        const issued = hasCertificate && certStatus !== "VOIDED";
        certTd.appendChild(createBadgeNode(issued ? "active" : certStatus === "VOIDED" ? "danger" : "inactive", issued ? "Issued" : certStatus === "VOIDED" ? "Voided" : "Not issued"));
        if (row?.certificateNumber) {
          const certNote = document.createElement("div");
          certNote.className = "table-note";
          const voidNote = certStatus === "VOIDED" && row?.voidReason ? ` · ${row.voidReason}` : "";
          certNote.textContent = `${row.certificateNumber}${voidNote}`;
          certTd.appendChild(certNote);
        }
        tr.appendChild(certTd);

        const actionsTd = document.createElement("td");
        actionsTd.className = "member-actions-cell";
        const wrap = document.createElement("div");
        wrap.className = "actions-cell";
        if (issued) {
          const viewButton = document.createElement("button");
          viewButton.className = "btn ghost";
          viewButton.type = "button";
          viewButton.dataset.financeSection18aAction = "view";
          viewButton.dataset.certificateId = String(row?.certificateId || "");
          viewButton.textContent = "View";
          const emailButton = document.createElement("button");
          emailButton.className = "btn ghost";
          emailButton.type = "button";
          emailButton.dataset.financeSection18aAction = "email";
          emailButton.dataset.certificateId = String(row?.certificateId || "");
          emailButton.disabled = !row?.donorEmail;
          emailButton.textContent = "Email";
          const voidButton = document.createElement("button");
          voidButton.className = "btn danger";
          voidButton.type = "button";
          voidButton.dataset.financeSection18aAction = "void";
          voidButton.dataset.certificateId = String(row?.certificateId || "");
          voidButton.textContent = "Void";
          wrap.append(viewButton, emailButton, voidButton);
        } else if (hasCertificate) {
          const viewButton = document.createElement("button");
          viewButton.className = "btn ghost";
          viewButton.type = "button";
          viewButton.dataset.financeSection18aAction = "view";
          viewButton.dataset.certificateId = String(row?.certificateId || "");
          viewButton.textContent = "View";
          const reissueButton = document.createElement("button");
          reissueButton.className = "btn ghost";
          reissueButton.type = "button";
          reissueButton.dataset.financeSection18aAction = "reissue";
          reissueButton.dataset.certificateId = String(row?.certificateId || "");
          reissueButton.textContent = "Reissue";
          wrap.append(viewButton, reissueButton);
        } else {
          const button = document.createElement("button");
          button.className = "btn ghost";
          button.type = "button";
          button.dataset.financeSection18aAction = "issue";
          button.dataset.donorKey = String(row?.donorKey || "");
          button.textContent = "Issue certificate";
          wrap.appendChild(button);
        }
        actionsTd.appendChild(wrap);
        tr.appendChild(actionsTd);
        return tr;
      })
    );
  }

  function renderFinanceAnnualSummary(summaryData) {
    const rows = Array.isArray(summaryData?.months) ? summaryData.months : [];
    const summary = summaryData?.summary || { income: 0, expenses: 0, net: 0, incomeCount: 0, expenseCount: 0 };
    state.financeAnnualRows = rows;
    state.financeAnnualSummary = summary;

    if (el.financeAnnualMeta) {
      if (summaryData?.unavailable) {
        el.financeAnnualMeta.textContent = summaryData?.error || "Annual summary is unavailable.";
      } else {
        el.financeAnnualMeta.textContent = `${summaryData?.year || new Date().getFullYear()} · ${formatMoney(summary.income || 0)} in · ${formatMoney(summary.expenses || 0)} out`;
      }
    }
    if (el.financeAnnualIncomeTotal) el.financeAnnualIncomeTotal.textContent = formatMoney(summary.income || 0);
    if (el.financeAnnualExpenseTotal) el.financeAnnualExpenseTotal.textContent = formatMoney(summary.expenses || 0);
    if (el.financeAnnualNetTotal) {
      el.financeAnnualNetTotal.textContent = formatMoney(summary.net || 0);
      el.financeAnnualNetTotal.classList.toggle("danger-text", Number(summary.net || 0) < 0);
    }
    if (el.financeAnnualBestMonth) {
      const bestMonth = rows.reduce((best, row) => {
        const value = Number(row?.net || 0);
        if (!best || value > Number(best.net || 0)) return row;
        return best;
      }, null);
      el.financeAnnualBestMonth.textContent =
        bestMonth && (Number(bestMonth.income || 0) || Number(bestMonth.expenses || 0))
          ? `${bestMonth.label || formatDateOnly(bestMonth.monthStart)} · ${formatMoney(bestMonth.net || 0)}`
          : "-";
    }

    if (el.financeAnnualBody) {
      if (!rows.length) {
        renderEmpty(
          el.financeAnnualBody,
          4,
          summaryData?.unavailable ? summaryData?.error || "Annual summary is unavailable." : "No annual summary yet."
        );
      } else {
        renderRowsWithFragment(
          el.financeAnnualBody,
          rows.map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(row?.label || formatDateOnly(row?.monthStart)));
            const incomeTd = createTableCell(formatMoney(row?.income || 0));
            const expenseTd = createTableCell(formatMoney(row?.expenses || 0));
            const netTd = createTableCell(formatMoney(row?.net || 0));
            if (Number(row?.net || 0) < 0) netTd.classList.add("danger-text");
            tr.append(incomeTd, expenseTd, netTd);
            return tr;
          })
        );
      }
    }
  }

  function printAnnualFinanceReport() {
    const rows = Array.isArray(state.financeAnnualRows) ? state.financeAnnualRows : [];
    const summary = state.financeAnnualSummary || {};
    if (!rows.length) {
      toast("Annual report is still loading or has no rows to print.", "error");
      return;
    }

    const year = rows[0]?.monthStart ? String(rows[0].monthStart).slice(0, 4) : String(new Date().getFullYear());
    const churchName = state.church?.name || state.profile?.churchName || "Church";
    const rowHtml = rows.map((row) => `
      <tr>
        <td>${escapeHtml(row?.label || formatDateOnly(row?.monthStart))}</td>
        <td>${escapeHtml(formatMoney(row?.income || 0))}</td>
        <td>${escapeHtml(formatMoney(row?.expenses || 0))}</td>
        <td class="${Number(row?.net || 0) < 0 ? "negative" : ""}">${escapeHtml(formatMoney(row?.net || 0))}</td>
      </tr>
    `).join("");
    const html = `<!doctype html>
      <html>
        <head>
          <meta charset="utf-8" />
          <title>${escapeHtml(churchName)} Annual Finance Report ${escapeHtml(year)}</title>
          <style>
            @page { margin: 22mm; }
            body { font-family: Arial, sans-serif; color: #0a0a0a; margin: 0; }
            .brand { color: #0ba896; font-weight: 800; letter-spacing: .08em; text-transform: uppercase; font-size: 11px; }
            h1 { margin: 8px 0 4px; font-size: 28px; }
            .meta { color: #666; margin: 0 0 24px; }
            .summary { display: grid; grid-template-columns: repeat(3, 1fr); gap: 10px; margin: 20px 0; }
            .box { border: 1px solid #e5e5e5; border-radius: 12px; padding: 14px; }
            .box span { display: block; color: #777; font-size: 10px; font-weight: 700; letter-spacing: .08em; text-transform: uppercase; }
            .box strong { display: block; margin-top: 6px; font-size: 20px; }
            table { width: 100%; border-collapse: collapse; margin-top: 18px; }
            th, td { border-bottom: 1px solid #e8e8e8; padding: 10px; text-align: left; font-size: 13px; }
            th { background: #f7f7f7; color: #555; font-size: 10px; letter-spacing: .08em; text-transform: uppercase; }
            td:not(:first-child), th:not(:first-child) { text-align: right; }
            .negative { color: #b91c1c; }
            .note { margin-top: 18px; color: #666; font-size: 12px; line-height: 1.45; }
          </style>
        </head>
        <body>
          <div class="brand">ChurPay finance</div>
          <h1>Annual Finance Report</h1>
          <p class="meta">${escapeHtml(churchName)} · ${escapeHtml(year)} financial year · Generated ${escapeHtml(formatDate(new Date().toISOString()))}</p>
          <div class="summary">
            <div class="box"><span>Income</span><strong>${escapeHtml(formatMoney(summary.income || 0))}</strong></div>
            <div class="box"><span>Expenses</span><strong>${escapeHtml(formatMoney(summary.expenses || 0))}</strong></div>
            <div class="box"><span>Surplus / deficit</span><strong class="${Number(summary.net || 0) < 0 ? "negative" : ""}">${escapeHtml(formatMoney(summary.net || 0))}</strong></div>
          </div>
          <table>
            <thead><tr><th>Month</th><th>Income</th><th>Expenses</th><th>Net</th></tr></thead>
            <tbody>${rowHtml}</tbody>
          </table>
          <p class="note">This report includes finalized giving, other income, and approved expenses only. Pending, rejected, duplicate, and protected statement rows are excluded until reviewed.</p>
        </body>
      </html>`;

    const reportWindow = window.open("", "_blank", "noopener,noreferrer");
    if (!reportWindow) {
      toast("Allow pop-ups to print the annual report.", "error");
      return;
    }
    reportWindow.document.open();
    reportWindow.document.write(html);
    reportWindow.document.close();
    reportWindow.focus();
    setTimeout(() => reportWindow.print(), 350);
  }

  function auditExpenseLabel(row) {
    const source = row?.afterData || row?.beforeData || {};
    const payee = row?.payee || source?.payee || "";
    const category = row?.category || source?.category || "";
    const amount = Number(row?.amount || source?.amount || 0);
    return [payee || category || "Expense", amount ? formatMoney(amount) : ""].filter(Boolean).join(" · ");
  }

  function auditActionLabel(action) {
    const normalized = String(action || "").trim().toUpperCase();
    if (normalized === "CREATE") return "Created";
    if (normalized === "UPDATE") return "Edited";
    if (normalized === "APPROVE") return "Approved";
    if (normalized === "REJECT") return "Rejected";
    if (normalized === "VOID") return "Voided";
    if (normalized === "RECEIPT_UPLOAD") return "Receipt attached";
    if (normalized === "RECEIPT_DELETE") return "Receipt removed";
    return labelizeToken(normalized || "UPDATE");
  }

  function auditDataValue(data, keys) {
    if (!data || typeof data !== "object") return "";
    for (const key of keys) {
      if (data[key] !== undefined && data[key] !== null && String(data[key]).trim() !== "") return data[key];
    }
    return "";
  }

  function formatAuditDataValue(label, value) {
    if (value === undefined || value === null || value === "") return "-";
    if (label === "Amount") return formatMoney(value);
    if (label === "Date") return formatDateOnly(value);
    if (label === "Status") return labelizeToken(value);
    return String(value);
  }

  function createAuditChangeNode(row) {
    const action = String(row?.action || "").trim().toUpperCase();
    const before = row?.beforeData || {};
    const after = row?.afterData || {};
    const node = document.createElement("div");
    node.className = "finance-audit-change-list";

    const addLine = (text) => {
      const span = document.createElement("span");
      span.textContent = text;
      node.appendChild(span);
    };

    if (action === "RECEIPT_UPLOAD") {
      addLine(`Attached ${auditDataValue(after, ["filename"]) || "receipt"}`);
      return node;
    }
    if (action === "RECEIPT_DELETE") {
      addLine(`Removed ${auditDataValue(before, ["filename"]) || "receipt"}`);
      return node;
    }
    if (action === "CREATE") {
      addLine("Created record");
      return node;
    }
    if (action === "VOID") {
      addLine("Status Active -> Voided");
      return node;
    }
    if (action === "APPROVE") {
      addLine("Status -> Approved");
      return node;
    }
    if (action === "REJECT") {
      addLine("Status -> Rejected");
      return node;
    }

    const fields = [
      ["Amount", ["amount"]],
      ["Category", ["category"]],
      ["Payee", ["payee"]],
      ["Description", ["description"]],
      ["Reference", ["reference"]],
      ["Date", ["expenseDate", "expense_date"]],
      ["Source", ["source"]],
      ["Status", ["status"]],
    ];
    fields.forEach(([label, keys]) => {
      const oldValue = auditDataValue(before, keys);
      const newValue = auditDataValue(after, keys);
      if (String(oldValue ?? "") !== String(newValue ?? "")) {
        addLine(`${label}: ${formatAuditDataValue(label, oldValue)} -> ${formatAuditDataValue(label, newValue)}`);
      }
    });
    if (!node.children.length) addLine("No visible field changes");
    return node;
  }

  function renderFinanceExpenseAudit(auditData) {
    const rows = Array.isArray(auditData?.logs) ? auditData.logs : [];
    state.financeExpenseAuditRows = rows;
    state.financeExpenseAuditMeta = auditData?.meta || { count: rows.length, returned: rows.length, limit: 20, offset: 0 };

    if (el.financeExpenseAuditMeta) {
      if (auditData?.unavailable) {
        el.financeExpenseAuditMeta.textContent = auditData?.error || "Audit history is unavailable.";
      } else {
        const count = Number(state.financeExpenseAuditMeta.count || rows.length || 0);
        el.financeExpenseAuditMeta.textContent = count ? `${formatCount(count)} change${count === 1 ? "" : "s"}` : "0 changes";
      }
    }

    if (el.financeExpenseAuditBody) {
      if (!rows.length) {
        renderEmpty(
          el.financeExpenseAuditBody,
          6,
          auditData?.unavailable ? auditData?.error || "Audit history is unavailable." : "No expense changes yet."
        );
      } else {
        renderRowsWithFragment(
          el.financeExpenseAuditBody,
          rows.map((row) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(auditActionLabel(row?.action)));
            tr.appendChild(createTableCell(row?.actorName || row?.actorEmail || "System"));
            tr.appendChild(createTableCell(auditExpenseLabel(row)));
            tr.appendChild(createTableCell(createAuditChangeNode(row)));
            tr.appendChild(createTableCell(row?.reason || "-"));
            tr.appendChild(createTableCell(formatDateOnly(row?.createdAt)));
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
    renderSkeletonRows(el.financeExpensesBody, 4, 6);
    const data = await safeFinanceParityRequest(
      () => apiRequest("/api/admin/expenses" + buildQuery({ limit: 250, offset: 0 })),
      { expenses: [], meta: { count: 0, returned: 0, limit: 250, offset: 0 } }
    );
    renderFinanceExpenses(data);
    return data;
  }

  async function loadFinanceCashGivings() {
    renderSkeletonRows(el.financeCashBody, 4, 6);
    const data = await safeFinanceParityRequest(
      () => apiRequest("/api/admin/cash-givings" + buildQuery({ limit: 20, offset: 0 })),
      { cashGivings: [], meta: { count: 0, returned: 0, limit: 20, offset: 0 } }
    );
    renderFinanceCashGivings(data);
    return data;
  }

  async function loadFinanceCashDeposits() {
    renderSkeletonRows(el.financeCashDepositsBody, 4, 6);
    const data = await safeFinanceParityRequest(
      () => apiRequest("/api/admin/cash-deposits" + buildQuery({ limit: 12, offset: 0 })),
      { deposits: [], meta: { count: 0, returned: 0, limit: 12, offset: 0 } }
    );
    renderFinanceCashDeposits(data);
    return data;
  }

  function defaultBudgetMonth() {
    return isoStartOfMonthLocal().slice(0, 7);
  }

  function readBudgetMonth() {
    const value = String(el.budgetMonthInput?.value || state.financeBudgetMonth || defaultBudgetMonth()).slice(0, 7);
    state.financeBudgetMonth = /^\d{4}-\d{2}$/.test(value) ? value : defaultBudgetMonth();
    if (el.budgetMonthInput) el.budgetMonthInput.value = state.financeBudgetMonth;
    return state.financeBudgetMonth;
  }

  function budgetUsagePct(row) {
    const budget = Math.max(0, Number(row?.budgetAmount || 0));
    const actual = Math.max(0, Number(row?.actualAmount || 0));
    if (budget <= 0) return actual > 0 ? 100 : 0;
    return Math.round((actual / budget) * 100);
  }

  function renderBudgetUsedCell(row) {
    const pct = budgetUsagePct(row);
    const cell = document.createElement("td");
    const wrap = document.createElement("div");
    wrap.className = "budget-used-cell";
    const progress = document.createElement("div");
    progress.className = "budget-progress";
    const bar = document.createElement("span");
    bar.className = pct > 100 ? "budget-progress-bar is-over" : "budget-progress-bar";
    bar.style.width = `${Math.min(100, Math.max(0, pct))}%`;
    progress.appendChild(bar);
    const meta = document.createElement("span");
    meta.className = "budget-used-meta";
    meta.textContent = `${pct}% used`;
    wrap.append(progress, meta);
    cell.appendChild(wrap);
    return cell;
  }

  function prefillBudgetForm(row) {
    if (!row) return;
    if (el.budgetCategoryInput) el.budgetCategoryInput.value = row.category || "";
    if (el.budgetAmountInput) el.budgetAmountInput.value = Number(row.budgetAmount || 0).toFixed(2);
    if (el.budgetNotesInput) el.budgetNotesInput.value = row.notes || "";
    el.budgetAmountInput?.focus?.();
  }

  function renderFinanceBudget(data) {
    const rows = Array.isArray(data?.budgets) ? data.budgets : [];
    const summary = data?.summary || { totalBudget: 0, totalActual: 0, remaining: 0 };
    const month = String(data?.month || state.financeBudgetMonth || defaultBudgetMonth()).slice(0, 7);
    state.financeBudgetMonth = month;
    state.financeBudgetRows = rows;
    state.financeBudgetSummary = summary;

    if (el.budgetMonthInput) el.budgetMonthInput.value = month;
    const monthLabel = formatMonthLabel(`${month}-01`);
    const totalBudget = Number(summary.totalBudget || 0);
    const totalActual = Number(summary.totalActual || 0);
    const remaining = Number(summary.remaining || totalBudget - totalActual);

    if (el.budgetMeta) {
      el.budgetMeta.textContent = `${monthLabel} budget: ${formatMoney(totalBudget)} planned, ${formatMoney(totalActual)} spent.`;
    }
    if (el.budgetExpenseMeta) {
      el.budgetExpenseMeta.textContent = rows.length ? `${formatCount(rows.length)} categories` : "No categories";
    }
    if (el.budgetTotalAmount) el.budgetTotalAmount.textContent = formatMoney(totalBudget);
    if (el.budgetActualAmount) el.budgetActualAmount.textContent = formatMoney(totalActual);
    if (el.budgetRemainingAmount) {
      el.budgetRemainingAmount.textContent = formatMoney(remaining);
      el.budgetRemainingAmount.classList.toggle("is-negative", remaining < 0);
    }

    renderExpensePie(
      el.budgetExpensePie,
      rows.map((row) => ({
        category: row.category,
        amount: row.actualAmount,
        count: row.expenseCount,
      })),
      { centerLabel: monthLabel, emptyText: "No expenses dated in this budget month yet." }
    );

    if (!el.budgetRowsBody) return;
    if (!rows.length) {
      renderEmpty(el.budgetRowsBody, 5, "No budget lines or expenses for this month yet.");
      return;
    }

    renderRowsWithFragment(
      el.budgetRowsBody,
      rows.map((row) => {
        const tr = document.createElement("tr");
        tr.className = "budget-row";
        tr.tabIndex = 0;
        tr.dataset.budgetCategory = row.category || "";

        const categoryTd = document.createElement("td");
        const category = document.createElement("strong");
        category.textContent = row.category || "Uncategorised";
        categoryTd.appendChild(category);
        const note = document.createElement("div");
        note.className = "table-note";
        note.textContent = row.notes || `${formatCount(row.expenseCount || 0)} expense row(s)`;
        categoryTd.appendChild(note);
        tr.appendChild(categoryTd);

        tr.appendChild(createTableCell(formatMoney(row.budgetAmount || 0)));
        tr.appendChild(createTableCell(formatMoney(row.actualAmount || 0)));

        const remainingTd = createTableCell(formatMoney(row.remaining || 0));
        remainingTd.classList.toggle("is-negative", Number(row.remaining || 0) < 0);
        tr.appendChild(remainingTd);

        tr.appendChild(renderBudgetUsedCell(row));

        tr.addEventListener("click", () => prefillBudgetForm(row));
        tr.addEventListener("keydown", (event) => {
          if (event.key === "Enter" || event.key === " ") {
            event.preventDefault();
            prefillBudgetForm(row);
          }
        });
        return tr;
      })
    );
  }

  async function loadFinanceBudget() {
    const month = readBudgetMonth();
    renderSkeletonRows(el.budgetRowsBody, 5, 4);
    if (el.budgetMeta) el.budgetMeta.textContent = "Loading budget...";
    const data = await apiRequest("/api/admin/budgets" + buildQuery({ month }));
    renderFinanceBudget(data);
    return data;
  }

  async function submitFinanceBudget(event) {
    event?.preventDefault?.();
    const month = readBudgetMonth();
    const category = String(el.budgetCategoryInput?.value || "").trim();
    const budgetAmount = Number(el.budgetAmountInput?.value || 0);
    const notes = String(el.budgetNotesInput?.value || "").trim();
    if (!category) {
      toast("Choose an expense category for this budget line.", "error");
      el.budgetCategoryInput?.focus?.();
      return;
    }
    if (!Number.isFinite(budgetAmount) || budgetAmount < 0) {
      toast("Budget amount must be zero or more.", "error");
      el.budgetAmountInput?.focus?.();
      return;
    }
    setBusy(el.saveBudgetBtn, true, "Saving...", "Save budget");
    try {
      await apiRequest("/api/admin/budgets", {
        method: "POST",
        body: { month, category, budgetAmount, notes },
      });
      toast("Budget saved.", "success");
      if (el.budgetAmountInput) el.budgetAmountInput.value = "";
      if (el.budgetNotesInput) el.budgetNotesInput.value = "";
      await loadFinanceBudget();
    } finally {
      setBusy(el.saveBudgetBtn, false, "Saving...", "Save budget");
    }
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

  function parseManualDonationLines(value) {
    const moneyPattern = /(?:R\s*)?-?\d+(?:[\s,]\d{3})*(?:[.,]\d{1,2})?/gi;
    const lines = String(value || "")
      .split(/\r?\n/)
      .map((line) => line.trim())
      .filter(Boolean);

    return lines.map((line) => {
      const matches = Array.from(line.matchAll(moneyPattern)).filter((match) => String(match[0] || "").trim());
      const amountMatch = matches[matches.length - 1];
      const amount = amountMatch ? Math.abs(parseStatementAmount(amountMatch[0])) : 0;
      const beforeAmount = amountMatch ? line.slice(0, amountMatch.index) : line;
      const afterAmount = amountMatch ? line.slice(Number(amountMatch.index || 0) + String(amountMatch[0] || "").length) : "";
      const fundInput = `${beforeAmount} ${afterAmount}`
        .replace(/[:=|•,;-]+/g, " ")
        .replace(/\s+/g, " ")
        .trim();
      const fund = resolveFundInput(fundInput);
      return { line, fundInput, fund, amount };
    });
  }

  function normalizeStatementMatchText(value) {
    return String(value || "")
      .trim()
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, " ")
      .replace(/\s+/g, " ")
      .trim();
  }

  function matchStatementFundFromStatementText(statementText) {
    const haystack = normalizeStatementMatchText(statementText);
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
    if (
      /\b(bank charge|bank fee|bank fees|service fee|service charge|monthly fee|monthly account fee|account fee|ledger fee|admin fee|transaction fee|cash deposit fee|deposit fee|debit order fee|stop order fee|card fee|pos fee|atm fee|notification fee|sms fee|commission|fees?|charges?)\b/.test(text)
    ) {
      return "Bank fees";
    }
    if (/\b(electricity|water|municipal|municipality|utility|utilities|rates)\b/.test(text)) return "Utilities";
    if (/\b(rent|lease|property)\b/.test(text)) return "Rent";
    if (/\b(salary|wage|payroll|stipend|honorarium)\b/.test(text)) return "Payroll";
    if (/\b(refund|reversal|reversed|chargeback)\b/.test(text)) return "Refunds";
    if (/\b(transfer|eft|inter account|internal)\b/.test(text)) return "Transfers";
    if (/\b(subscription|software|domain|hosting|license|licence)\b/.test(text)) return "Subscriptions";
    if (/\b(grocery|supplies|stationery|cleaning|equipment)\b/.test(text)) return "Supplies";
    if (/\b(fuel|petrol|diesel|engen|shell|bp|caltex|total)\b/.test(text)) return "Fuel";
    if (/\b(uber|bolt|transport|taxi|bus|parking)\b/.test(text)) return "Transport";
    if (/\b(airtime|data|mobile|vodacom|mtn|telkom|cell c)\b/.test(text)) return "Airtime";
    if (/\b(repair|maintenance|service)\b/.test(text)) return "Repairs";
    return "Other expense";
  }

  function deriveStatementIncomeCategory(description) {
    const text = normalizeStatementMatchText(description);
    if (!text) return "Other income";
    if (/\b(refund|reversal|reversed|chargeback)\b/.test(text)) return "Refund received";
    if (/\b(interest|int credit)\b/.test(text)) return "Interest";
    if (/\b(rent|rental|lease)\b/.test(text)) return "Rental income";
    if (/\b(grant)\b/.test(text)) return "Grant";
    if (/\b(sponsor|sponsorship)\b/.test(text)) return "Sponsorship";
    if (/\b(project|building|campaign)\b/.test(text)) return "Project income";
    if (/\b(transfer|eft|inter account|internal)\b/.test(text)) return "Transfers";
    if (/\b(deposit|cash deposit|credit)\b/.test(text)) return "Bank deposit";
    return "Other income";
  }

  function statementImportSkipLabel(reason) {
    const key = String(reason || "").trim().toUpperCase();
    if (key === "PAYSTACK_SETTLEMENT") return "Paystack settlement already recorded";
    if (key === "ALREADY_POSTED" || key === "DUPLICATE") return "Already posted";
    if (key === "TRANSFER") return "Transfer skipped";
    if (key === "UNMATCHED_INCOME") return "Needs income category";
    if (key === "GENERIC_EXPENSE") return "Needs expense review";
    if (key === "MIXED_AMOUNTS") return "Mixed row needs review";
    return "Skipped";
  }

  function isProtectedStatementSkip(row) {
    const key = String(row?.skipReason || row?.importType || "").trim().toUpperCase();
    return key === "PAYSTACK_SETTLEMENT" || key === "ALREADY_POSTED" || key === "DUPLICATE";
  }

  function statementImportStatusMeta(row) {
    const status = String(row?.importStatus || "SKIPPED").trim().toUpperCase();
    if (status === "POSTED") return { className: "paid", label: "Posted" };
    if (status === "DUPLICATE") return { className: "inactive", label: "Duplicate" };
    if (status === "SKIPPED" && isProtectedStatementSkip(row)) return { className: "inactive", label: "Protected" };
    if (status === "SKIPPED") return { className: "failed", label: "Needs action" };
    return { className: "pending", label: labelizeToken(status) };
  }

  function statementImportPostedLabel(row) {
    const paymentRef = row?.postedPaymentReference || row?.postedPaymentIntentId;
    if (paymentRef) return `Giving transaction · ${paymentRef}`;

    const expenseRef = row?.postedExpenseReference || row?.postedExpenseId;
    if (expenseRef || row?.postedExpensePayee || row?.postedExpenseCategory) {
      return [
        "Expense",
        row?.postedExpensePayee || row?.postedExpenseCategory || "",
        expenseRef ? `Ref ${expenseRef}` : "",
      ].filter(Boolean).join(" · ");
    }

    const incomeRef = row?.postedIncomeReference || row?.postedIncomeId;
    if (incomeRef || row?.postedIncomePayer || row?.postedIncomeCategory) {
      return [
        "Other income",
        row?.postedIncomePayer || row?.postedIncomeCategory || "",
        incomeRef ? `Ref ${incomeRef}` : "",
      ].filter(Boolean).join(" · ");
    }

    return "";
  }

  function createStatementImportDetailNode(row) {
    const wrapper = document.createElement("div");
    wrapper.className = "statement-import-detail";

    const reference = document.createElement("strong");
    reference.className = "statement-import-reference";
    reference.textContent = row?.reference || "No reference";

    const description = document.createElement("div");
    description.className = "statement-import-description";
    description.textContent = row?.description || "No statement description";

    const source = document.createElement("div");
    source.className = "table-note";
    source.textContent = [row?.fileName ? `File: ${row.fileName}` : "", row?.updatedAt ? `Saved ${formatDate(row.updatedAt)}` : ""]
      .filter(Boolean)
      .join(" · ");

    wrapper.append(reference, description);
    if (source.textContent) wrapper.appendChild(source);
    return wrapper;
  }

  function createStatementImportAllocationNode(row) {
    const wrapper = document.createElement("div");
    wrapper.className = "statement-import-posted";

    const postedLabel = statementImportPostedLabel(row);
    if (postedLabel) {
      const posted = document.createElement("strong");
      posted.textContent = postedLabel;
      wrapper.appendChild(posted);
    }

    const allocation = [row?.fundName, row?.incomeCategory, row?.expenseCategory].filter(Boolean).join(" · ");
    const allocationNote = document.createElement("div");
    allocationNote.className = "table-note";
    allocationNote.textContent = allocation || (postedLabel ? "Linked accounting record" : "No allocation yet");
    wrapper.appendChild(allocationNote);
    return wrapper;
  }

  function statementImportRulesScope() {
    return String(state.church?.id || state.profile?.churchId || state.profile?.churchName || "default")
      .trim()
      .toLowerCase()
      .replace(/[^a-z0-9-]+/g, "-")
      .slice(0, 80);
  }

  function loadStatementImportRules() {
    try {
      const raw = window.localStorage.getItem(`${STATEMENT_IMPORT_RULES_KEY}.${statementImportRulesScope()}`);
      const parsed = raw ? JSON.parse(raw) : {};
      return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
    } catch (_) {
      return {};
    }
  }

  function saveStatementImportRules(rules) {
    try {
      window.localStorage.setItem(`${STATEMENT_IMPORT_RULES_KEY}.${statementImportRulesScope()}`, JSON.stringify(rules || {}));
    } catch (_) {
      // Local rule memory is a convenience only; import still works without it.
    }
  }

  function statementImportRuleKey(row) {
    return statementImportRuleKeys(row)[0] || "";
  }

  function statementImportRuleKeys(row) {
    const reference = normalizeStatementMatchText(row?.reference);
    const description = normalizeStatementMatchText(row?.description);
    const keys = [];
    const addKey = (value) => {
      const key = String(value || "")
        .replace(/\b\d{6,}\b/g, "")
        .replace(/\s+/g, " ")
        .trim()
        .slice(0, 140);
      if (key.length >= 4 && !keys.includes(key)) keys.push(key);
    };
    addKey(reference);
    addKey(description);
    return keys;
  }

  function applyStatementManualRule(row, rule) {
    if (!row || !rule) return row;
    if (rule.kind === "income" && Number(row.incomeAmount || 0) > 0 && Number(row.expenseAmount || 0) <= 0) {
      const incomeCategory = String(rule.incomeCategory || "").trim();
      const fundId = String(rule.fundId || "").trim();
      return {
        ...row,
        fundId: fundId || "",
        fundName: fundId ? rule.fundName || row.fundName : "",
        incomeCategory: incomeCategory || row.incomeCategory || deriveStatementIncomeCategory([row.reference, row.description, row.sourceLine].filter(Boolean).join(" ")),
        importType: fundId ? "GIVING_INCOME" : incomeCategory ? "OTHER_INCOME" : row.importType,
        reviewStatus: fundId || incomeCategory ? "READY" : row.reviewStatus,
        skipImport: fundId || incomeCategory ? false : row.skipImport,
        skipReason: fundId || incomeCategory ? "" : row.skipReason,
      };
    }
    if (rule.kind === "expense" && Number(row.expenseAmount || 0) > 0 && Number(row.incomeAmount || 0) <= 0) {
      const category = String(rule.expenseCategory || "").trim();
      return {
        ...row,
        expenseCategory: category || row.expenseCategory,
        importType: category ? "EXPENSE" : row.importType,
        reviewStatus: category ? "READY" : row.reviewStatus,
        skipImport: category ? false : row.skipImport,
        skipReason: category ? "" : row.skipReason,
      };
    }
    return row;
  }

  function applySavedStatementImportRules(rows) {
    const rules = loadStatementImportRules();
    return rows.map((row) => {
      const keys = statementImportRuleKeys(row);
      const rule = keys.map((key) => rules[key]).find(Boolean);
      return rule ? applyStatementManualRule(row, rule) : row;
    });
  }

  function isPaystackStatementSettlement(description, reference) {
    const text = normalizeStatementMatchText([description, reference].filter(Boolean).join(" "));
    if (!text) return false;
    return /\b(paystack|pay stack|settlement|churpay pty ltd|churpay pty|churpay)\b|(?:^|\b)pstk[\s_-]*\d+/i.test(text);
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
    const annotated = rows.map((row) => {
      const reference = String(row?.reference || "").trim();
      const description = String(row?.description || "").trim();
      const sourceLine = String(row?.sourceLine || "").trim();
      const matchText = [reference, description, sourceLine].filter(Boolean).join(" ");
      const isIncome = Number(row?.incomeAmount || 0) > 0;
      const isExpense = Number(row?.expenseAmount || 0) > 0;
      const isPaystackSettlement = isIncome && isPaystackStatementSettlement(row?.description, row?.reference);
      const matchedFund = isIncome ? matchStatementFundFromStatementText(matchText) : null;
      const fund = matchedFund || null;
      const expenseCategory = isExpense ? deriveStatementExpenseCategory(matchText) : "";
      const incomeCategory = isIncome ? deriveStatementIncomeCategory(matchText) : "";
      let importType = "IGNORE";
      let reviewStatus = "SKIPPED";
      let skipImport = true;
      let skipReason = "";

      if (isIncome && isExpense) {
        importType = "NEEDS_REVIEW";
        skipReason = "MIXED_AMOUNTS";
      } else if (isPaystackSettlement) {
        importType = "PAYSTACK_SETTLEMENT";
        skipReason = "PAYSTACK_SETTLEMENT";
      } else if (isIncome) {
        if (fund?.id) {
          importType = "GIVING_INCOME";
          reviewStatus = "READY";
          skipImport = false;
        } else {
          importType = "OTHER_INCOME";
          reviewStatus = "READY";
          skipImport = false;
        }
      } else if (isExpense) {
        importType = "EXPENSE";
        reviewStatus = "READY";
        skipImport = false;
      }

      return {
        ...row,
        importType,
        reviewStatus,
        skipImport,
        ...(skipReason ? { skipReason } : {}),
        ...(fund?.id ? { fundId: fund.id, fundName: fund.name || fund.code || "Fund" } : {}),
        ...(incomeCategory ? { incomeCategory } : {}),
        ...(expenseCategory ? { expenseCategory } : {}),
      };
    });
    return applySavedStatementImportRules(annotated);
  }

  function summarizeAnnotatedStatementRows(rows) {
    return rows.reduce(
      (summary, row) => {
        const income = Number(row?.incomeAmount || 0);
        const expense = Number(row?.expenseAmount || 0);
        if (
          row?.reviewStatus === "READY" &&
          !row?.skipImport &&
          (row?.importType === "GIVING_INCOME" || row?.importType === "OTHER_INCOME")
        ) {
          summary.readyIncomeCount += 1;
          summary.readyIncomeTotal += income;
        } else if (row?.reviewStatus === "READY" && !row?.skipImport && row?.importType === "EXPENSE") {
          summary.readyExpenseCount += 1;
          summary.readyExpenseTotal += expense;
        } else {
          summary.skippedCount += 1;
          summary.skippedIncomeTotal += income;
          summary.skippedExpenseTotal += expense;
          const reason = String(row?.skipReason || row?.importType || "SKIPPED").toUpperCase();
          const bucket = isProtectedStatementSkip(row) ? "protected" : "needsAction";
          summary[`${bucket}Count`] += 1;
          summary[`${bucket}IncomeTotal`] += income;
          summary[`${bucket}ExpenseTotal`] += expense;
          if (!summary.reasons[reason]) {
            summary.reasons[reason] = { count: 0, incomeTotal: 0, expenseTotal: 0 };
          }
          summary.reasons[reason].count += 1;
          summary.reasons[reason].incomeTotal += income;
          summary.reasons[reason].expenseTotal += expense;
        }
        return summary;
      },
      {
        readyIncomeCount: 0,
        readyIncomeTotal: 0,
        readyExpenseCount: 0,
        readyExpenseTotal: 0,
        skippedCount: 0,
        skippedIncomeTotal: 0,
        skippedExpenseTotal: 0,
        protectedCount: 0,
        protectedIncomeTotal: 0,
        protectedExpenseTotal: 0,
        needsActionCount: 0,
        needsActionIncomeTotal: 0,
        needsActionExpenseTotal: 0,
        reasons: {},
      }
    );
  }

  function createStatementReviewChip(label, tone = "neutral") {
    const chip = document.createElement("span");
    chip.className = `statement-review-chip ${tone}`;
    chip.textContent = label;
    return chip;
  }

  function createStatementReviewSelect(options, value, placeholder = "Choose...") {
    const select = document.createElement("select");
    select.className = "statement-review-select";
    const first = document.createElement("option");
    first.value = "";
    first.textContent = placeholder;
    select.appendChild(first);
    options.forEach((option) => {
      const item = document.createElement("option");
      const optionValue = typeof option === "string" ? option : option.value;
      item.value = optionValue;
      item.textContent = typeof option === "string" ? option : option.label;
      select.appendChild(item);
    });
    select.value = value || "";
    return select;
  }

  function createStatementReviewCategoryInput(value, options = STATEMENT_EXPENSE_CATEGORY_OPTIONS, placeholder = "Type or choose category") {
    const wrapper = document.createElement("div");
    wrapper.className = "statement-review-category-control";
    const input = document.createElement("input");
    input.className = "statement-review-select statement-review-category-input";
    input.type = "text";
    input.placeholder = placeholder;
    input.value = value && value !== "Bank statement" ? value : "";
    const suggestions = document.createElement("div");
    suggestions.className = "statement-review-category-suggestions";
    options.forEach((category) => {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "statement-review-category-option";
      button.textContent = category;
      button.addEventListener("click", () => {
        input.value = category;
        input.dispatchEvent(new Event("change", { bubbles: true }));
      });
      suggestions.appendChild(button);
    });
    wrapper.append(input, suggestions);
    return { wrapper, input };
  }

  function statementReviewRowKey(row) {
    return [
      row?.date,
      row?.reference,
      row?.description,
      Number(row?.incomeAmount || 0).toFixed(2),
      Number(row?.expenseAmount || 0).toFixed(2),
    ]
      .map((part) => String(part || "").trim())
      .join("|")
      .slice(0, 500);
  }

  function renderStatementReviewRows(rows, onManualRule) {
    const wrapper = document.createElement("div");
    wrapper.className = "statement-review-list";
    const countNote = document.createElement("p");
    countNote.className = "statement-review-list-note";
    countNote.textContent = `Showing all ${formatCount(rows.length)} parsed statement row(s).`;
    wrapper.appendChild(countNote);

    rows.forEach((row, rowIndex) => {
      const item = document.createElement("div");
      item.className = `statement-review-row ${row.reviewStatus === "READY" ? "is-ready" : "is-skipped"}`;
      item.dataset.reviewRowKey = statementReviewRowKey(row);

      const main = document.createElement("div");
      main.className = "statement-review-main";
      const sourceLine = String(row.sourceLine || "").trim();
      const description = String(row.description || "").trim();
      const reference = String(row.reference || "").trim();
      const title = document.createElement("strong");
      title.textContent = sourceLine || description || reference || "Statement row";
      const meta = document.createElement("span");
      meta.textContent = [
        row.date,
        reference ? `Reference: ${reference}` : "",
        description ? `Description: ${description}` : "",
      ].filter(Boolean).join(" · ");
      main.append(title, meta);

      const details = document.createElement("div");
      details.className = "statement-review-details";
      if (Number(row.incomeAmount || 0) > 0) {
        details.append(createStatementReviewChip(`In ${formatMoney(row.incomeAmount)}`, row.reviewStatus === "READY" ? "success" : "muted"));
      }
      if (Number(row.expenseAmount || 0) > 0) {
        details.append(createStatementReviewChip(`Out ${formatMoney(row.expenseAmount)}`, row.reviewStatus === "READY" ? "danger" : "muted"));
      }
      if (row.fundName) details.append(createStatementReviewChip(row.fundName, "primary"));
      if (row.importType === "OTHER_INCOME" && row.incomeCategory) details.append(createStatementReviewChip(row.incomeCategory, "neutral"));
      if (row.expenseCategory) details.append(createStatementReviewChip(row.expenseCategory, "neutral"));
      if (row.reviewStatus === "READY") {
        details.append(createStatementReviewChip("Ready", "success"));
      } else {
        details.append(createStatementReviewChip(statementImportSkipLabel(row.skipReason || row.importType), "warning"));
      }

      const controls = document.createElement("div");
      controls.className = "statement-review-controls";
      const isIncome = Number(row.incomeAmount || 0) > 0 && Number(row.expenseAmount || 0) <= 0;
      const isExpense = Number(row.expenseAmount || 0) > 0 && Number(row.incomeAmount || 0) <= 0;
      if (isIncome && row.skipReason !== "PAYSTACK_SETTLEMENT") {
        const fundOptions = state.funds
          .filter((fund) => fund?.id && fund.active !== false)
          .map((fund) => ({ value: fund.id, label: fund.name || fund.code || "Fund" }));
        const fundSelect = createStatementReviewSelect(fundOptions, row.fundId, "Post to giving fund");
        fundSelect.addEventListener("change", () => {
          const fund = state.funds.find((item) => String(item.id) === String(fundSelect.value));
          if (!fund?.id) return;
          onManualRule(rowIndex, {
            kind: "income",
            fundId: fund.id,
            fundName: fund.name || fund.code || "Fund",
          });
        });
        controls.appendChild(fundSelect);
        const { wrapper: incomeCategoryControl, input: incomeCategoryInput } = createStatementReviewCategoryInput(
          row.importType === "OTHER_INCOME" ? row.incomeCategory : "",
          STATEMENT_INCOME_CATEGORY_OPTIONS,
          "Or choose income category"
        );
        let lastAppliedIncomeCategory = String(row.importType === "OTHER_INCOME" ? row.incomeCategory || "" : "").trim();
        const applyIncomeCategory = () => {
          const incomeCategory = String(incomeCategoryInput.value || "").trim();
          if (!incomeCategory) return;
          if (incomeCategory === lastAppliedIncomeCategory) return;
          lastAppliedIncomeCategory = incomeCategory;
          onManualRule(rowIndex, {
            kind: "income",
            incomeCategory,
          });
        };
        incomeCategoryInput.addEventListener("change", applyIncomeCategory);
        incomeCategoryInput.addEventListener("blur", applyIncomeCategory);
        incomeCategoryInput.addEventListener("keydown", (event) => {
          if (event.key !== "Enter") return;
          event.preventDefault();
          applyIncomeCategory();
        });
        controls.appendChild(incomeCategoryControl);
      } else if (isExpense) {
        const { wrapper: categoryControl, input: categoryInput } = createStatementReviewCategoryInput(row.expenseCategory);
        let lastAppliedCategory = String(row.expenseCategory || "").trim();
        const applyCategory = () => {
          const category = String(categoryInput.value || "").trim();
          if (!category) return;
          if (category === lastAppliedCategory) return;
          lastAppliedCategory = category;
          onManualRule(rowIndex, {
            kind: "expense",
            expenseCategory: category,
          });
        };
        categoryInput.addEventListener("change", applyCategory);
        categoryInput.addEventListener("blur", applyCategory);
        categoryInput.addEventListener("keydown", (event) => {
          if (event.key !== "Enter") return;
          event.preventDefault();
          applyCategory();
        });
        controls.appendChild(categoryControl);
      }

      if (controls.childElementCount) {
        const hint = document.createElement("span");
        hint.className = "statement-review-control-hint";
        hint.textContent = "For income, choose a giving fund or an income category. ChurPay remembers matching references and descriptions.";
        controls.appendChild(hint);
      }

      item.append(main, details);
      if (controls.childElementCount) item.appendChild(controls);
      wrapper.appendChild(item);
    });
    return wrapper;
  }

  async function reviewStatementImportRows(annotatedRows, context = {}) {
    let reviewRows = annotatedRows.map((row) => ({ ...row }));
    let summary = summarizeAnnotatedStatementRows(reviewRows);
    let readyRows = reviewRows.filter((row) => row.reviewStatus === "READY" && !row.skipImport);
    const fileLabel = String(context?.fileName || "Selected statement").trim();
    const dateRange = context?.dateRange || statementRowsDateRange(reviewRows);
    const rangeLabel = dateRange?.from && dateRange?.to ? `${dateRange.from} to ${dateRange.to}` : "date range not detected";
    if (!el.statementImportReviewDialog || typeof el.statementImportReviewDialog.showModal !== "function") {
      const confirmed = await confirmAction({
        title: "Review statement import",
        body: `${fileLabel} (${rangeLabel}). Ready to import ${formatCount(summary.readyIncomeCount)} income row(s) (${formatMoney(summary.readyIncomeTotal)}) and ${formatCount(summary.readyExpenseCount)} expense row(s) (${formatMoney(summary.readyExpenseTotal)}). ${formatCount(summary.skippedCount)} unclear/settlement/transfer row(s) will be skipped.`,
        okLabel: "Import ready rows",
      });
      return confirmed ? reviewRows : null;
    }

    return new Promise((resolve) => {
      if (el.statementImportReviewSummary) {
        el.statementImportReviewSummary.textContent = `Preparing ${fileLabel} (${rangeLabel})...`;
      }
      if (el.statementImportReviewBody) {
        el.statementImportReviewBody.innerHTML = "";
      }
      const applyManualRule = (rowIndex, rule) => {
        const sourceRow = reviewRows[rowIndex];
        const keys = statementImportRuleKeys(sourceRow);
        if (!keys.length) return;
        const body = el.statementImportReviewBody;
        const list = body?.querySelector?.(".statement-review-list");
        const anchorRowKey = statementReviewRowKey(sourceRow);
        const anchorNode = Array.from(list?.querySelectorAll?.(".statement-review-row") || body?.querySelectorAll?.(".statement-review-row") || []).find(
          (node) => node.dataset.reviewRowKey === anchorRowKey
        );
        const anchorOffset = anchorNode && list ? anchorNode.offsetTop - list.scrollTop : null;
        const rules = loadStatementImportRules();
        const savedRule = { ...rule, updatedAt: new Date().toISOString() };
        keys.forEach((key) => {
          rules[key] = savedRule;
        });
        saveStatementImportRules(rules);
        const keySet = new Set(keys);
        reviewRows = reviewRows.map((row) => {
          const matchesRule = statementImportRuleKeys(row).some((key) => keySet.has(key));
          return matchesRule ? applyStatementManualRule(row, rule) : row;
        });
        renderReview({
          restoreScrollTop: list?.scrollTop || body?.scrollTop || 0,
          anchorRowKey,
          anchorOffset,
        });
      };

      const renderReview = ({ restoreScrollTop = null, anchorRowKey = "", anchorOffset = null } = {}) => {
        summary = summarizeAnnotatedStatementRows(reviewRows);
        readyRows = reviewRows.filter((row) => row.reviewStatus === "READY" && !row.skipImport);
        const body = el.statementImportReviewBody;
        const dialogScrollTop = el.statementImportReviewDialog?.scrollTop || 0;
        const needsActionTotal = summary.needsActionIncomeTotal + summary.needsActionExpenseTotal;
        const protectedTotal = summary.protectedIncomeTotal + summary.protectedExpenseTotal;
        el.statementImportReviewSummary.textContent = `${fileLabel} · ${rangeLabel}. Ready: ${formatCount(summary.readyIncomeCount)} income row(s) ${formatMoney(summary.readyIncomeTotal)} and ${formatCount(summary.readyExpenseCount)} expense row(s) ${formatMoney(summary.readyExpenseTotal)}. Needs action: ${formatCount(summary.needsActionCount)} row(s) ${formatMoney(needsActionTotal)}. Protected from duplicate posting: ${formatCount(summary.protectedCount)} row(s) ${formatMoney(protectedTotal)}.`;
        body.innerHTML = "";

        const summaryGrid = document.createElement("div");
        summaryGrid.className = "statement-review-summary-grid";
        [
          ["Ready income", `${formatMoney(summary.readyIncomeTotal)} · ${formatCount(summary.readyIncomeCount)}`, "success"],
          ["Ready expenses", `${formatMoney(summary.readyExpenseTotal)} · ${formatCount(summary.readyExpenseCount)}`, "danger"],
          ["Needs action", `${formatMoney(needsActionTotal)} · ${formatCount(summary.needsActionCount)}`, "warning"],
          ["Protected", `${formatMoney(protectedTotal)} · ${formatCount(summary.protectedCount)}`, "neutral"],
        ].forEach(([label, value, tone]) => {
          const card = document.createElement("div");
          card.className = `statement-review-summary-card ${tone}`;
          const small = document.createElement("span");
          small.textContent = label;
          const strong = document.createElement("strong");
          strong.textContent = value;
          card.append(small, strong);
          summaryGrid.appendChild(card);
        });

        const help = document.createElement("p");
        help.className = "statement-review-help";
        help.textContent = "Choose a fund or expense category for rows that need action. Paystack settlements are protected because those gifts are already counted from Paystack transactions, so posting the bank payout again would duplicate income.";

        const reasonList = document.createElement("div");
        reasonList.className = "statement-review-reasons";
        Object.entries(summary.reasons || {}).forEach(([reason, info]) => {
          const amount = Number(info?.incomeTotal || 0) + Number(info?.expenseTotal || 0);
          const chip = createStatementReviewChip(`${statementImportSkipLabel(reason)} · ${formatMoney(amount)} · ${formatCount(info?.count || 0)} row(s)`, isProtectedStatementSkip({ skipReason: reason }) ? "neutral" : "warning");
          reasonList.appendChild(chip);
        });

        body.append(summaryGrid, help);
        if (reasonList.childElementCount) body.appendChild(reasonList);
        body.appendChild(renderStatementReviewRows(reviewRows, applyManualRule));
        el.statementImportReviewConfirmBtn.disabled = !readyRows.length;
        el.statementImportReviewConfirmBtn.textContent = readyRows.length ? "Import ready rows" : "Nothing ready to import";
        window.requestAnimationFrame(() => {
          const list = body.querySelector(".statement-review-list");
          const scrollTarget = list || body;
          let nextScrollTop = Number.isFinite(restoreScrollTop) ? restoreScrollTop : scrollTarget.scrollTop;
          if (anchorRowKey && Number.isFinite(anchorOffset)) {
            const nextAnchorNode = Array.from(scrollTarget.querySelectorAll(".statement-review-row")).find(
              (node) => node.dataset.reviewRowKey === anchorRowKey
            );
            if (nextAnchorNode) nextScrollTop = Math.max(0, nextAnchorNode.offsetTop - anchorOffset);
          }
          scrollTarget.scrollTop = nextScrollTop;
          if (el.statementImportReviewDialog) el.statementImportReviewDialog.scrollTop = dialogScrollTop;
        });
      };

      renderReview();

      const cleanup = (value) => {
        el.statementImportReviewCancelBtn.removeEventListener("click", onCancel);
        el.statementImportReviewConfirmBtn.removeEventListener("click", onConfirm);
        el.statementImportReviewDialog.removeEventListener("cancel", onCancel);
        el.statementImportReviewDialog.removeEventListener("close", onClose);
        resolve(value);
      };
      const onCancel = (event) => {
        event?.preventDefault?.();
        el.statementImportReviewDialog.close("cancel");
      };
      const onConfirm = () => {
        el.statementImportReviewDialog.close("ok");
      };
      const onClose = () => cleanup(el.statementImportReviewDialog.returnValue === "ok" ? reviewRows : null);

      el.statementImportReviewCancelBtn.addEventListener("click", onCancel);
      el.statementImportReviewConfirmBtn.addEventListener("click", onConfirm);
      el.statementImportReviewDialog.addEventListener("cancel", onCancel);
      el.statementImportReviewDialog.addEventListener("close", onClose);
      el.statementImportReviewDialog.showModal();
    });
  }

  async function refreshFinanceAndTransactions() {
    const reads = [loadFinanceWorkspace(), loadTransactions(), loadDashboard()];
    if (state.currentTab === "payouts") reads.push(loadFinancePayouts());
    if (state.currentTab === "budget") reads.push(loadFinanceBudget());
    await Promise.all(reads);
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
    const lineValue = await promptAction({
      title: "Giving lines",
      body: fundHint
        ? `Enter each fund and amount on its own line. Available funds: ${fundHint}`
        : "Enter each fund and amount on its own line.",
      detail: "Example:\nTithe 500\nGeneral Offering 200",
      label: "Fund amounts",
      placeholder: "Tithe 500\nGeneral Offering 200",
      multiline: true,
      okLabel: "Next",
    });
    if (lineValue === null) return;
    const donationLines = parseManualDonationLines(lineValue);
    if (!donationLines.length) {
      toast("Add at least one fund and amount, for example: Tithe 500.", "error");
      return;
    }
    const invalidLine = donationLines.find((line) => !line.fund?.id || !Number.isFinite(line.amount) || line.amount <= 0);
    if (invalidLine) {
      toast(`Check this giving line: ${invalidLine.line}. Use a valid fund name/code and amount.`, "error", 6000);
      return;
    }

    const noteValue = await promptAction({
      title: "Optional note",
      body: "Add a note or leave it blank.",
      label: "Note",
      placeholder: "Sunday cash total",
      okLabel: "Next",
    });
    if (noteValue === null) return;

    const note = String(noteValue || "").trim();
    const donationDateValue = await promptAction({
      title: "Giving date",
      body: "Use the service/giving date, not the day you are recording it.",
      label: "Giving date",
      placeholder: "YYYY-MM-DD",
      value: isoTodayLocal(),
      inputType: "date",
      okLabel: "Record donation",
    });
    if (donationDateValue === null) return;
    const donationDate = toDateInputValue(donationDateValue) || isoTodayLocal();
    await Promise.all(
      donationLines.map((line) =>
        apiRequest("/api/admin/manual-donations", {
          method: "POST",
          body: {
            fundId: line.fund.id,
            amount: line.amount,
            donorMode,
            ...(donorName ? { donorName } : {}),
            donationDate,
            ...(note ? { notes: note } : {}),
          },
        })
      )
    );
    toast(donationLines.length === 1 ? "Donation recorded." : `${formatCount(donationLines.length)} donation lines recorded.`, "success");
    await refreshFinanceAndTransactions();
  }

  async function submitFinanceCashDeposit(event) {
    event?.preventDefault?.();
    const amount = Number(el.financeCashDepositAmountInput?.value || 0);
    const depositDate = String(el.financeCashDepositDateInput?.value || isoTodayLocal()).trim();
    applyCashDepositDefaultGivingRange();
    const defaultRange = cashDepositDefaultGivingRange(depositDate);
    const coverageStart = String(el.financeCashDepositStartInput?.value || defaultRange.start).trim();
    const coverageEnd = String(el.financeCashDepositEndInput?.value || defaultRange.end).trim();
    const bankReference = String(el.financeCashDepositReferenceInput?.value || "").trim();
    const sourceAccountName = String(el.financeCashDepositSourceInput?.value || "").trim();
    if (!Number.isFinite(amount) || amount <= 0) {
      toast("Enter a valid deposit amount.", "error");
      return;
    }
    setBusy(el.createFinanceCashDepositBtn, true, "Creating...", "Create deposit");
    try {
      await apiRequest("/api/admin/cash-deposits", {
        method: "POST",
        body: {
          amount,
          depositDate,
          coverageStart,
          coverageEnd,
          ...(bankReference ? { bankReference } : {}),
          ...(sourceAccountName ? { sourceAccountName } : {}),
          autoMatch: true,
        },
      });
      if (el.financeCashDepositAmountInput) el.financeCashDepositAmountInput.value = "";
      if (el.financeCashDepositReferenceInput) el.financeCashDepositReferenceInput.value = "";
      applyCashDepositDefaultGivingRange({ force: true });
      toast("Cash deposit created and matched to cash giving dates where possible.", "success");
      await Promise.all([loadFinanceCashDeposits(), loadFinanceDonors(), loadDashboard()]);
    } finally {
      setBusy(el.createFinanceCashDepositBtn, false, "Creating...", "Create deposit");
    }
  }

  async function addFinanceCashDepositAllocation(depositId) {
    await loadFunds();
    if (!state.funds.length) {
      toast("Create a fund first before splitting a deposit into giving lines.", "error");
      return;
    }
    const deposit = state.financeCashDepositRows.find((row) => String(row?.id || "") === String(depositId)) || null;
    const remaining = Number(deposit?.differenceAmount || 0);
    const typeRaw = await promptAction({
      title: "Add deposit split",
      body: "Type donor for personal/family offering, unrecorded for loose cash, or variance for shortage/correction.",
      label: "Split type",
      placeholder: "donor",
      value: remaining < 0 ? "variance" : "donor",
      okLabel: "Next",
    });
    if (typeRaw === null) return;
    const typeKey = String(typeRaw || "").trim().toLowerCase();
    const allocationType =
      typeKey.startsWith("var") || typeKey.startsWith("short") || typeKey.startsWith("adjust")
        ? "ADJUSTMENT"
        : typeKey.startsWith("donor") || typeKey.startsWith("named")
        ? "DONOR_GIVING"
        : "UNRECORDED_CASH";
    let donorName = "";
    if (allocationType === "DONOR_GIVING") {
      donorName = String(
        (await promptAction({
          title: "Donor name",
          body: "Enter the giver's name for this part of the mixed deposit.",
          label: "Donor name",
          placeholder: "Mzwakhe Mzizi",
          okLabel: "Next",
        })) || ""
      ).trim();
      if (!donorName) {
        toast("Donor name is required for donor giving splits.", "error");
        return;
      }
    }
    const amountRaw = await promptAction({
      title: "Split amount",
      body: remaining ? `Current difference is ${formatMoney(remaining)}. Use a negative amount for shortages.` : "Enter the amount for this split.",
      label: "Amount",
      placeholder: "150.00",
      value: remaining ? String(remaining.toFixed(2)) : "",
      inputType: "number",
      okLabel: "Next",
    });
    if (amountRaw === null) return;
    const amount = Number(amountRaw);
    if (!Number.isFinite(amount) || (allocationType === "ADJUSTMENT" ? amount === 0 : amount <= 0)) {
      toast("Enter a valid split amount.", "error");
      return;
    }
    let fund = null;
    if (allocationType !== "ADJUSTMENT") {
      const fundHint = state.funds
        .slice(0, 6)
        .map((row) => row?.code || row?.name || "")
        .filter(Boolean)
        .join(", ");
      const fundRaw = await promptAction({
        title: "Fund",
        body: fundHint ? `Choose the fund for this split. Available: ${fundHint}` : "Choose the fund for this split.",
        label: "Fund name or code",
        placeholder: "Tithe",
        okLabel: "Next",
      });
      if (fundRaw === null) return;
      fund = resolveFundInput(fundRaw);
      if (!fund?.id) {
        toast("Could not find that fund. Use the fund name or code exactly.", "error");
        return;
      }
    }
    let donationDate = "";
    if (allocationType !== "ADJUSTMENT") {
      const defaultDate = toDateInputValue(deposit?.coverageEnd || deposit?.depositDate || isoTodayLocal()) || isoTodayLocal();
      const donationDateRaw = await promptAction({
        title: "Giving date",
        body: "Use the service/giving date this unrecorded cash belongs to.",
        label: "Giving date",
        placeholder: "YYYY-MM-DD",
        value: defaultDate,
        inputType: "date",
        okLabel: "Next",
      });
      if (donationDateRaw === null) return;
      donationDate = toDateInputValue(donationDateRaw);
      if (!donationDate) {
        toast("Enter a valid giving date.", "error");
        return;
      }
    }
    const descriptionRaw = await promptAction({
      title: "Split note",
      body: "Add a short note for audit.",
      label: "Note",
      placeholder:
        allocationType === "ADJUSTMENT"
          ? "Cash shortage / correction / still to deposit"
          : allocationType === "DONOR_GIVING"
          ? "Part of mixed deposit"
          : "Loose offering not individually captured",
      okLabel: "Add split",
    });
    if (descriptionRaw === null) return;
    await apiRequest(`/api/admin/cash-deposits/${encodeURIComponent(depositId)}/allocations`, {
      method: "POST",
      body: {
        allocationType,
        amount,
        ...(fund?.id ? { fundId: fund.id } : {}),
        ...(donorName ? { donorName } : {}),
        ...(donationDate ? { donationDate } : {}),
        description: String(descriptionRaw || "").trim(),
      },
    });
    toast("Deposit split added.", "success");
    await refreshFinanceAndTransactions();
  }

  async function reconcileFinanceCashDeposit(depositId) {
    const ok = await confirmAction({
      title: "Reconcile cash deposit",
      body: "Mark this deposit as reconciled? This confirms the recorded cash and split lines equal the bank deposit.",
      okLabel: "Reconcile",
    });
    if (!ok) return;
    await apiRequest(`/api/admin/cash-deposits/${encodeURIComponent(depositId)}/reconcile`, { method: "POST" });
    toast("Cash deposit reconciled.", "success");
    await loadFinanceCashDeposits();
  }

  async function onFinanceCashDepositAction(event) {
    const button = event?.target?.closest?.("[data-cash-deposit-action]");
    if (!button) return;
    const action = String(button.getAttribute("data-cash-deposit-action") || "").trim();
    const depositId = String(button.getAttribute("data-id") || "").trim();
    if (!depositId) return;
    try {
      setBusy(button, true, action === "reconcile" ? "Reconciling..." : "Adding...", button.textContent || "Action");
      if (action === "allocate") await addFinanceCashDepositAllocation(depositId);
      if (action === "reconcile") await reconcileFinanceCashDeposit(depositId);
    } catch (err) {
      toast(err.message || "Could not update cash deposit", "error");
    } finally {
      setBusy(button, false, action === "reconcile" ? "Reconciling..." : "Adding...", action === "reconcile" ? "Reconcile" : "Add split");
    }
  }

  async function recordOtherIncome() {
    const category = await promptAction({
      title: "Record other income",
      body: "Use this for hall hire, grants, book sales, refunds, interest, or any non-donation income.",
      label: "Category",
      placeholder: "Rental income / Grant / Book sales",
      okLabel: "Next",
    });
    if (category === null) return;
    const categoryText = String(category || "").trim();
    if (!categoryText) {
      toast("Add an income category.", "error");
      return;
    }

    const payer = await promptAction({
      title: "Income payer",
      body: "Who paid this income? Leave blank if unknown.",
      label: "Payer",
      placeholder: "Community hall tenant",
      okLabel: "Next",
    });
    if (payer === null) return;

    const amountRaw = await promptAction({
      title: "Income amount",
      body: "Enter the amount received.",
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

    const incomeDate = await promptAction({
      title: "Income date",
      body: "Use the date money was received.",
      label: "Date",
      placeholder: isoTodayLocal(),
      value: isoTodayLocal(),
      inputType: "date",
      okLabel: "Next",
    });
    if (incomeDate === null) return;
    const incomeDateText = String(incomeDate || "").trim().slice(0, 10);

    const description = await promptAction({
      title: "Income description",
      body: "Add a description or leave it blank.",
      label: "Description",
      placeholder: "Hall hire for Saturday event",
      okLabel: "Record income",
    });
    if (description === null) return;

    await apiRequest("/api/admin/other-income", {
      method: "POST",
      body: {
        category: categoryText,
        payer: String(payer || "").trim(),
        amount,
        incomeDate: /^\d{4}-\d{2}-\d{2}$/.test(incomeDateText) ? incomeDateText : isoTodayLocal(),
        description: String(description || "").trim(),
      },
    });
    toast("Income recorded.", "success");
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

    const vatRaw = await promptAction({
      title: "VAT input",
      body: "Optional. If this expense has claimable VAT, enter the VAT portion. Leave blank for none.",
      label: "VAT amount",
      placeholder: "0.00",
      inputType: "number",
      okLabel: "Next",
    });
    if (vatRaw === null) return;
    const vatAmount = vatRaw === "" ? 0 : Number(vatRaw || 0);
    if (!Number.isFinite(vatAmount) || vatAmount < 0 || vatAmount > amount) {
      toast("VAT amount must be zero or less than the expense amount.", "error");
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
        vatAmount,
      },
    });
    toast("Expense submitted for approval.", "success");
    await refreshFinanceAndTransactions();
  }

  async function editFinanceExpense(expenseId) {
    const id = String(expenseId || "").trim();
    const row = state.financeExpenseRows.find((item) => String(item?.id || "") === id);
    if (!id || !row) return;

    const payee = await promptAction({
      title: "Edit expense",
      body: "Update who was paid or what this expense is for.",
      label: "Payee",
      placeholder: "Electricity / Municipality",
      value: row.payee || row.category || "",
      okLabel: "Next",
    });
    if (payee === null) return;
    const payeeText = String(payee || "").trim();

    const category = await promptAction({
      title: "Expense category",
      body: "Choose or enter the category used for budgets and expense reports.",
      label: "Category",
      placeholder: "Utilities",
      value: row.category || row.payee || "",
      okLabel: "Next",
    });
    if (category === null) return;
    const categoryText = String(category || "").trim();

    const amountRaw = await promptAction({
      title: "Expense amount",
      body: "Update the amount spent.",
      label: "Amount",
      placeholder: "1250",
      value: String(Number(row.amount || 0) || ""),
      inputType: "number",
      okLabel: "Next",
    });
    if (amountRaw === null) return;
    const amount = Number(amountRaw || 0);
    if (!Number.isFinite(amount) || amount <= 0) {
      toast("Enter an amount greater than zero.", "error");
      return;
    }

    const vatRaw = await promptAction({
      title: "VAT input",
      body: "Optional. If this expense has claimable VAT, enter the VAT portion. Leave blank for none.",
      label: "VAT amount",
      placeholder: "0.00",
      value: Number(row.vatAmount || 0) ? String(Number(row.vatAmount || 0)) : "",
      inputType: "number",
      okLabel: "Next",
    });
    if (vatRaw === null) return;
    const vatAmount = vatRaw === "" ? 0 : Number(vatRaw || 0);
    if (!Number.isFinite(vatAmount) || vatAmount < 0 || vatAmount > amount) {
      toast("VAT amount must be zero or less than the expense amount.", "error");
      return;
    }

    const expenseDate = await promptAction({
      title: "Expense date",
      body: "Use the bank statement or receipt date.",
      label: "Date",
      placeholder: isoTodayLocal(),
      value: String(row.expenseDate || row.createdAt || isoTodayLocal()).slice(0, 10),
      inputType: "date",
      okLabel: "Next",
    });
    if (expenseDate === null) return;
    const expenseDateText = String(expenseDate || "").trim().slice(0, 10);

    const description = await promptAction({
      title: "Expense description",
      body: "Add details for the accountant or leave it blank.",
      label: "Description",
      placeholder: "April utilities payment",
      value: row.description || "",
      okLabel: "Save expense",
    });
    if (description === null) return;

    if (!payeeText && !categoryText && !String(description || "").trim()) {
      toast("Add a payee, category, or description.", "error");
      return;
    }

    await apiRequest(`/api/admin/expenses/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body: {
        payee: payeeText,
        category: categoryText,
        description: String(description || "").trim(),
        reference: row.reference || "",
        source: row.source || "MANUAL",
        expenseDate: /^\d{4}-\d{2}-\d{2}$/.test(expenseDateText) ? expenseDateText : isoTodayLocal(),
        notes: row.notes || "",
        amount,
        vatAmount,
      },
    });
    toast("Expense updated and sent for approval.", "success");
    await refreshFinanceAndTransactions();
  }

  async function voidFinanceExpense(expenseId) {
    const id = String(expenseId || "").trim();
    const row = state.financeExpenseRows.find((item) => String(item?.id || "") === id);
    if (!id || !row) return;

    const reason = await promptAction({
      title: "Void expense",
      body: `Void ${formatMoney(row.amount || 0)} for ${row.payee || row.category || "this expense"}? This removes it from finance totals but keeps an audit record.`,
      label: "Reason",
      placeholder: "Duplicate import / incorrect amount / wrong category",
      okLabel: "Void expense",
      okVariant: "danger",
    });
    if (reason === null) return;

    const confirmed = await confirmAction({
      title: "Void expense?",
      body: "This expense will no longer count in dashboards, budgets, or statements.",
      okLabel: "Void",
    });
    if (!confirmed) return;

    await apiRequest(`/api/admin/expenses/${encodeURIComponent(id)}/void`, {
      method: "POST",
      body: { reason: String(reason || "").trim() },
    });
    toast("Expense voided.", "success");
    await refreshFinanceAndTransactions();
  }

  async function approveFinanceExpense(expenseId) {
    const id = String(expenseId || "").trim();
    const row = state.financeExpenseRows.find((item) => String(item?.id || "") === id);
    if (!id || !row) return;

    const confirmed = await confirmAction({
      title: "Approve expense?",
      body: `${formatMoney(row.amount || 0)} for ${row.payee || row.category || "this expense"} will count in budgets, statements, and finance totals.`,
      okLabel: "Approve",
    });
    if (!confirmed) return;

    await apiRequest(`/api/admin/expenses/${encodeURIComponent(id)}/approve`, {
      method: "POST",
      body: {},
    });
    toast("Expense approved.", "success");
    await refreshFinanceAndTransactions();
  }

  async function rejectFinanceExpense(expenseId) {
    const id = String(expenseId || "").trim();
    const row = state.financeExpenseRows.find((item) => String(item?.id || "") === id);
    if (!id || !row) return;

    const reason = await promptAction({
      title: "Reject expense",
      body: `${formatMoney(row.amount || 0)} for ${row.payee || row.category || "this expense"} will stay in history but will not count in finance totals.`,
      label: "Reason",
      placeholder: "Duplicate / wrong receipt / needs correction",
      okLabel: "Reject expense",
      okVariant: "danger",
    });
    if (reason === null) return;
    const reasonText = String(reason || "").trim();
    if (!reasonText) {
      toast("Add a reason before rejecting this expense.", "error");
      return;
    }

    await apiRequest(`/api/admin/expenses/${encodeURIComponent(id)}/reject`, {
      method: "POST",
      body: { reason: reasonText },
    });
    toast("Expense rejected.", "success");
    await refreshFinanceAndTransactions();
  }

  function attachFinanceExpenseReceipt(expenseId) {
    const id = String(expenseId || "").trim();
    const row = state.financeExpenseRows.find((item) => String(item?.id || "") === id);
    if (!id || !row) throw new Error("Expense not found.");
    if (!el.expenseReceiptFileInput) throw new Error("Receipt upload is unavailable right now.");
    state.pendingExpenseReceiptId = id;
    el.expenseReceiptFileInput.value = "";
    el.expenseReceiptFileInput.click();
  }

  async function uploadFinanceExpenseReceipt(file) {
    const expenseId = String(state.pendingExpenseReceiptId || "").trim();
    state.pendingExpenseReceiptId = "";
    if (!expenseId || !file) return;
    const mimeType = String(file.type || "");
    const fileName = String(file.name || "expense-receipt").trim();
    const allowed = /^(application\/pdf|image\/png|image\/jpeg|image\/webp)$/i.test(mimeType) || /\.(pdf|png|jpe?g|webp)$/i.test(fileName);
    if (!allowed) throw new Error("Upload a PDF, PNG, JPG, or WebP receipt.");
    const fileBase64 = await readFileAsDataUrl(file, { label: "receipt", maxBytes: 8 * 1024 * 1024 });
    await apiRequest(`/api/admin/expenses/${encodeURIComponent(expenseId)}/receipts`, {
      method: "POST",
      body: { fileName, mimeType, fileBase64 },
    });
    toast("Receipt attached.", "success");
    await refreshFinanceAndTransactions();
  }

  async function openFinanceExpenseReceipt(expenseId, receiptId) {
    const id = String(expenseId || "").trim();
    const rid = String(receiptId || "").trim();
    if (!id || !rid) throw new Error("Receipt not found.");
    const res = await fetch(`/api/admin/expenses/${encodeURIComponent(id)}/receipts/${encodeURIComponent(rid)}/download?inline=1`, {
      headers: state.token ? { Authorization: `Bearer ${state.token}` } : {},
    });
    if (!res.ok) throw new Error("Could not open receipt.");
    const blob = await res.blob();
    const url = URL.createObjectURL(blob);
    const opened = window.open(url, "_blank", "noopener");
    if (!opened) toast("Receipt opened in a new tab. Allow popups if you do not see it.", "info");
    setTimeout(() => URL.revokeObjectURL(url), 60 * 1000);
  }

  async function onFinanceExpenseAction(event) {
    const button = event.target.closest("button[data-finance-expense-action]");
    if (!button) return;
    const action = String(button.dataset.financeExpenseAction || "").trim();
    const id = String(button.dataset.id || "").trim();
    try {
      if (action === "approve") await approveFinanceExpense(id);
      if (action === "reject") await rejectFinanceExpense(id);
      if (action === "edit") await editFinanceExpense(id);
      if (action === "void") await voidFinanceExpense(id);
      if (action === "receipt") attachFinanceExpenseReceipt(id);
      if (action === "open-receipt") await openFinanceExpenseReceipt(id, button.dataset.receiptId);
    } catch (err) {
      toast(err?.message || "Expense action failed.", "error");
    }
  }

  async function importStatementFile(file) {
    await loadFunds();
    if (!file) return;
    const fileName = String(file?.name || "statement").trim();
    const mimeType = String(file?.type || "");
    const isCsv = /\.csv$/i.test(fileName) || /csv|text\/plain/i.test(mimeType);
    const isPdf = /\.pdf$/i.test(fileName) || /application\/pdf/i.test(mimeType);
    if (!isCsv && !isPdf) {
      throw new Error(`${fileName} is not supported yet. Upload a bank statement as CSV or PDF.`);
    }
    if (!state.funds.length) {
      toast("Create a fund first before importing statement income.", "error");
      return;
    }

    let parsed = null;
    if (isPdf) {
      const fileBase64 = await readFileAsDataUrl(file, { label: "PDF statement", maxBytes: 12 * 1024 * 1024 });
      parsed = await apiRequest("/api/admin/statement-imports/parse-file", {
        method: "POST",
        body: {
          fileName,
          mimeType,
          fileBase64,
        },
      });
      const skipped = parsed?.summary?.skipped || {};
      const unclear = Number(skipped.unclearDirection || 0);
      if (unclear > 0) {
        toast(`${fileName}: ${formatCount(unclear)} PDF row(s) were skipped because debit/credit direction was not clear.`, "warning", 7000);
      }
    } else {
      const text = await readFileAsText(file);
      parsed = parseStatementCsv(text);
    }
    if (!parsed.rows.length) {
      throw new Error(`No usable income or expense rows were found in ${isPdf ? "that PDF" : "that CSV"}.`);
    }

    const fallbackFund = defaultStatementIncomeFund();
    let annotatedRows = annotateStatementRows(parsed.rows, fallbackFund);
    const dateRange = statementRowsDateRange(parsed.rows);
    const donationMode = "UNATTRIBUTED";

    const reviewedRows = await reviewStatementImportRows(annotatedRows, { fileName, dateRange });
    if (!reviewedRows) return;
    const readyRows = reviewedRows.filter((row) => row.reviewStatus === "READY" && !row.skipImport);
    if (!readyRows.length) {
      toast("No statement rows were safe to import. Review the skipped rows and record them manually if needed.", "error", 5000);
      return;
    }

    const result = await apiRequest("/api/admin/statement-imports", {
      method: "POST",
      body: {
        fundId: fallbackFund?.id || annotatedRows.find((row) => row.fundId)?.fundId || state.funds[0]?.id,
        donationMode,
        fileName,
        rows: reviewedRows,
      },
    });

    const summary = result?.summary || {};
    const importedIncome = Number(summary.importedIncomeCount || 0);
    const importedOtherIncome = Number(summary.importedOtherIncomeCount || 0);
    const importedExpenses = Number(summary.importedExpenseCount || 0);
    const skipped = Number(summary.skippedCount || 0);
    toast(
      `${fileName} imported. ${formatCount(importedIncome + importedOtherIncome)} income row(s) and ${formatCount(importedExpenses)} expense row(s) recorded${skipped ? `, ${formatCount(skipped)} skipped` : ""}.`,
      "success",
      5000
    );

    setStatementDateFilterRange(dateRange);
    await Promise.all([refreshFinanceAndTransactions(), loadStatementSummary().catch(() => null)]);
  }

  async function importStatementFiles(files) {
    const list = Array.from(files || []).filter(Boolean);
    if (!list.length) return;
    let completed = 0;
    for (const file of list) {
      await importStatementFile(file);
      completed += 1;
    }
    if (completed > 1) {
      toast(`${formatCount(completed)} statement files processed.`, "success", 5000);
    }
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

  async function loadFinancePledges() {
    renderSkeletonRows(el.financePledgesBody, 5, 7);
    return safeWorkspaceRequest(
      () => apiRequest("/api/admin/pledges" + buildQuery({ limit: 20, offset: 0 })),
      { pledges: [], summary: { active: 0, pledged: 0, received: 0, remaining: 0 }, meta: { count: 0, returned: 0, limit: 20, offset: 0 } }
    );
  }

  async function loadFinanceSection18a() {
    renderSkeletonRows(el.financeSection18aBody, 5, 5);
    return safeWorkspaceRequest(
      () => apiRequest("/api/admin/section18a/certificates" + buildQuery({ taxYear: state.financeSection18aTaxYear })),
      {
        enabled: false,
        donors: [],
        summary: { donorCount: 0, totalAmount: 0, issuedCount: 0, unissuedCount: 0 },
        taxYear: state.financeSection18aTaxYear,
      }
    );
  }

  async function loadFinanceAnnualSummary() {
    renderSkeletonRows(el.financeAnnualBody, 4, 4);
    return safeWorkspaceRequest(
      () => apiRequest("/api/admin/reports/annual-summary" + buildQuery({ year: new Date().getFullYear() })),
      {
        months: [],
        summary: { income: 0, expenses: 0, net: 0, incomeCount: 0, expenseCount: 0 },
        year: new Date().getFullYear(),
      }
    );
  }

  async function loadFinanceExpenseAudit() {
    renderSkeletonRows(el.financeExpenseAuditBody, 6, 4);
    return safeWorkspaceRequest(
      () => apiRequest("/api/admin/expense-audit-logs" + buildQuery({ limit: 20, offset: 0 })),
      { logs: [], meta: { count: 0, returned: 0, limit: 20, offset: 0 } }
    );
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

  function findFinanceFundByInput(value) {
    const key = String(value || "").trim().toLowerCase();
    if (!key) return null;
    return (
      state.funds.find((fund) => {
        const id = String(fund?.id || "").toLowerCase();
        const code = String(fund?.code || "").toLowerCase();
        const name = String(fund?.name || "").toLowerCase();
        return id === key || code === key || name === key;
      }) || null
    );
  }

  async function recordFinancePledge() {
    await loadFinanceFundOptions();
    if (!state.funds.length) {
      toast("Create a fund first before recording a pledge.", "error");
      return;
    }

    const fundHint = state.funds
      .slice(0, 8)
      .map((fund) => fund?.code || fund?.name || "")
      .filter(Boolean)
      .join(", ");
    const fundInput = await promptAction({
      title: "Record pledge",
      body: "Choose the fund this pledge belongs to.",
      detail: fundHint ? `Available funds: ${fundHint}` : "",
      label: "Fund code or name",
      placeholder: "building",
      okLabel: "Next",
    });
    if (fundInput === null) return;
    const fund = findFinanceFundByInput(fundInput);
    if (!fund) {
      toast("Fund not found. Use the fund code or exact fund name.", "error");
      return;
    }

    const donorName = String(
      (await promptAction({
        title: "Donor",
        body: "Enter the donor or family name.",
        label: "Donor name",
        placeholder: "Molemo family",
        okLabel: "Next",
      })) || ""
    ).trim();
    if (!donorName) {
      toast("Donor name is required.", "error");
      return;
    }

    const donorEmail = String(
      (await promptAction({
        title: "Donor email",
        body: "Optional. Add an email if you want ChurPay to match payments to this pledge.",
        label: "Email",
        placeholder: "member@example.com",
        okLabel: "Next",
      })) || ""
    ).trim();
    const donorPhone = String(
      (await promptAction({
        title: "Donor phone",
        body: "Optional. Add a phone number if email is not available.",
        label: "Phone",
        placeholder: "0820000000",
        okLabel: "Next",
      })) || ""
    ).trim();
    const amountRaw = await promptAction({
      title: "Pledge amount",
      body: `How much did ${donorName} pledge to ${fund.name || "this fund"}?`,
      label: "Amount",
      placeholder: "5000",
      inputType: "number",
      okLabel: "Next",
    });
    if (amountRaw === null) return;
    const pledgedAmount = Number(amountRaw);
    if (!Number.isFinite(pledgedAmount) || pledgedAmount <= 0) {
      toast("Enter a pledge amount greater than zero.", "error");
      return;
    }
    const targetDate = String(
      (await promptAction({
        title: "Target date",
        body: "Optional. Add the date they hope to complete the pledge.",
        label: "Target date",
        placeholder: "2026-12-31",
        inputType: "date",
        okLabel: "Next",
      })) || ""
    ).trim();
    const notes = String(
      (await promptAction({
        title: "Pledge notes",
        body: "Optional notes for finance review.",
        label: "Notes",
        placeholder: "Building campaign commitment",
        okLabel: "Save pledge",
        multiline: true,
      })) || ""
    ).trim();

    await apiRequest("/api/admin/pledges", {
      method: "POST",
      body: {
        fundId: fund.id,
        donorName,
        ...(donorEmail ? { donorEmail } : {}),
        ...(donorPhone ? { donorPhone } : {}),
        pledgedAmount,
        ...(targetDate ? { targetDate } : {}),
        ...(notes ? { notes } : {}),
      },
    });
    toast("Pledge recorded.", "success");
    const data = await loadFinancePledges();
    renderFinancePledges(data);
  }

  async function handleFinancePledgeAction(event) {
    const origin = event.target;
    if (!(origin instanceof Element)) return;
    const button = origin.closest("[data-finance-pledge-action]");
    if (!(button instanceof HTMLButtonElement)) return;
    const action = String(button.getAttribute("data-finance-pledge-action") || "").trim();
    const pledgeId = String(button.getAttribute("data-id") || "").trim();
    if (!pledgeId || !["fulfill", "cancel"].includes(action)) return;

    const pledge = state.financePledgeRows.find((row) => String(row?.id || "") === pledgeId) || null;
    const status = action === "fulfill" ? "FULFILLED" : "CANCELLED";
    const confirmed = await confirmAction({
      title: action === "fulfill" ? "Mark pledge fulfilled?" : "Cancel pledge?",
      body:
        action === "fulfill"
          ? `Mark ${pledge?.donorName || "this pledge"} as fulfilled?`
          : `Cancel ${pledge?.donorName || "this pledge"}? This keeps the history but removes it from active commitments.`,
      okLabel: action === "fulfill" ? "Mark fulfilled" : "Cancel pledge",
      okVariant: action === "cancel" ? "danger" : "primary",
    });
    if (!confirmed) return;

    setBusy(button, true, "Saving...", button.textContent || "Save");
    try {
      await apiRequest(`/api/admin/pledges/${encodeURIComponent(pledgeId)}`, {
        method: "PATCH",
        body: { status },
      });
      toast(action === "fulfill" ? "Pledge marked fulfilled." : "Pledge cancelled.", "success");
      const data = await loadFinancePledges();
      renderFinancePledges(data);
    } finally {
      setBusy(button, false, "Saving...", action === "fulfill" ? "Fulfil" : "Cancel");
    }
  }

  async function handleFinanceSection18aAction(event) {
    const origin = event.target;
    if (!(origin instanceof Element)) return;
    const button = origin.closest("[data-finance-section18a-action]");
    if (!(button instanceof HTMLButtonElement)) return;
    const action = String(button.getAttribute("data-finance-section18a-action") || "").trim();
    if (action === "view") {
      const certificateId = String(button.getAttribute("data-certificate-id") || "").trim();
      if (!certificateId) return;
      window.open(`/api/admin/section18a/certificates/${encodeURIComponent(certificateId)}/print`, "_blank", "noopener");
      return;
    }
    if (action === "email") {
      const certificateId = String(button.getAttribute("data-certificate-id") || "").trim();
      if (!certificateId) return;
      const confirmed = await confirmAction({
        title: "Email Section 18A certificate?",
        body: "Send this certificate to the donor email captured on the certificate.",
        okLabel: "Send email",
      });
      if (!confirmed) return;
      setBusy(button, true, "Sending...", "Email");
      try {
        await apiRequest(`/api/admin/section18a/certificates/${encodeURIComponent(certificateId)}/email`, { method: "POST" });
        toast("Section 18A certificate emailed.", "success");
      } finally {
        setBusy(button, false, "Sending...", "Email");
      }
      return;
    }
    if (action === "void") {
      const certificateId = String(button.getAttribute("data-certificate-id") || "").trim();
      if (!certificateId) return;
      const reason = await promptAction({
        title: "Void Section 18A certificate",
        body: "Add the reason for voiding this certificate. This is kept for audit history.",
        label: "Void reason",
        placeholder: "e.g. Incorrect donor details",
        okLabel: "Void certificate",
        okVariant: "danger",
        inputType: "textarea",
      });
      const voidReason = String(reason || "").trim();
      if (!voidReason) return;
      setBusy(button, true, "Voiding...", "Void");
      try {
        await apiRequest(`/api/admin/section18a/certificates/${encodeURIComponent(certificateId)}/void`, {
          method: "POST",
          body: { voidReason },
        });
        toast("Section 18A certificate voided.", "success");
        const data = await loadFinanceSection18a();
        renderFinanceSection18a(data);
      } finally {
        setBusy(button, false, "Voiding...", "Void");
      }
      return;
    }
    if (action === "reissue") {
      const certificateId = String(button.getAttribute("data-certificate-id") || "").trim();
      if (!certificateId) return;
      const confirmed = await confirmAction({
        title: "Reissue Section 18A certificate?",
        body: "This will recalculate eligible giving for the tax year and restore the certificate as issued.",
        okLabel: "Reissue",
      });
      if (!confirmed) return;
      setBusy(button, true, "Reissuing...", "Reissue");
      try {
        await apiRequest(`/api/admin/section18a/certificates/${encodeURIComponent(certificateId)}/reissue`, { method: "POST" });
        toast("Section 18A certificate reissued.", "success");
        const data = await loadFinanceSection18a();
        renderFinanceSection18a(data);
      } finally {
        setBusy(button, false, "Reissuing...", "Reissue");
      }
      return;
    }
    const donorKey = String(button.getAttribute("data-donor-key") || "").trim();
    if (action !== "issue" || !donorKey) return;

    const row = state.financeSection18aRows.find((item) => String(item?.donorKey || "") === donorKey) || null;
    const confirmed = await confirmAction({
      title: "Issue Section 18A certificate?",
      body: `Issue a numbered certificate for ${row?.donorName || row?.donorEmail || "this donor"} for ${formatMoney(row?.totalAmount || 0)}?`,
      okLabel: "Issue certificate",
      okVariant: "primary",
    });
    if (!confirmed) return;

    setBusy(button, true, "Issuing...", "Issue certificate");
    try {
      await apiRequest("/api/admin/section18a/certificates", {
        method: "POST",
        body: {
          taxYear: state.financeSection18aTaxYear,
          donorKey,
        },
      });
      toast("Section 18A certificate issued.", "success");
      const data = await loadFinanceSection18a();
      renderFinanceSection18a(data);
    } finally {
      setBusy(button, false, "Issuing...", "Issue certificate");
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

  function renderPlatformFeeTierMeta(platformFee) {
    if (!el.platformFeeTierMeta) return;
    const label = platformFee?.tierLabel || "Starter";
    const display = platformFee?.tierDisplay || "R2.50 + 1.5%";
    el.platformFeeTierMeta.textContent = `Platform fee tier: ${label} - ${display}`;
    if (el.platformTierFeaturesMeta) {
      const tier = state.portalSettings?.platformTier || {};
      const features = Array.isArray(tier.features) ? tier.features : [];
      const capacity = state.portalSettings?.memberCapacity || {};
      const capLimit = capacity?.limit || tier?.memberLimit || {};
      const capLabel = capLimit?.label || (capLimit?.max ? `up to ${formatCount(capLimit.max)} members` : "");
      const capCount = Number.isFinite(Number(capacity?.count)) ? `${formatCount(capacity.count)} current member(s)` : "";
      const capacityText = capLabel ? `Member capacity: ${capLabel}${capCount ? ` (${capCount})` : ""}. ` : "";
      el.platformTierFeaturesMeta.textContent = features.length
        ? `${capacityText}${tier.label || label} features: ${features.join(", ")}.`
        : `${capacityText}${label} features are managed by Churpay.`;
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
    const platformFee = state.portalSettings?.platformFee || null;
    const tierNote = platformFee?.tierLabel && platformFee?.tierDisplay
      ? `${platformFee.tierLabel} ${platformFee.tierDisplay}`
      : "Starter R2.50 + 1.5%, Growth R2.50 + 1.25%, Church+ R2.50 + 1%";
    const splitNote = ` Churpay platform fees follow your plan tier: ${tierNote}. The church subaccount receives the donation amount.`;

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
    if (el.financePreviousMonthExpenses) {
      el.financePreviousMonthExpenses.textContent = formatMoney(overview.previousMonthExpenses || 0);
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
            tr.appendChild(createTableCell(row.serviceDate ? formatDateOnly(row.serviceDate) : formatDate(row.createdAt || row.created_at)));
            return tr;
          })
        );
      }
    }

    renderPaystackSetupStatus(paystackStatus || {});
    updateFinanceHeroCopy();
    if (el.financeTrendCount) {
      el.financeTrendCount.textContent = "Last 12 statement months";
    }
    if (el.financeGraphTrendCount) {
      el.financeGraphTrendCount.textContent = "Statement-dated months";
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

  function payoutDateLabel(payout) {
    return formatDateOnly(payout?.settlementDate || payout?.settledAt || payout?.initiatedAt || payout?.createdAt);
  }

  function createPayoutAmountCell(payout = {}) {
    const td = document.createElement("td");
    const stack = document.createElement("div");
    stack.className = "payout-amount-stack";
    const rows = [
      ["Gross", formatMoney(payout.grossProcessedAmount || payout.amountZar)],
      ["Net", formatMoney(payout.netToChurchAmount || payout.amountZar)],
    ];
    if (payout.feeBreakdownPending) {
      rows.push(["Fees pending link", formatMoney(payout.unallocatedFeeAmount || 0), true]);
    } else {
      rows.push(["Paystack", formatMoney(payout.providerFeeAmount || 0)]);
      rows.push(["ChurPay", formatMoney(payout.platformFeeAmount || 0)]);
    }
    rows.forEach(([label, value, muted]) => {
      const line = document.createElement("span");
      line.className = muted ? "payout-amount-line is-muted" : "payout-amount-line";
      const strong = document.createElement("strong");
      strong.textContent = label;
      const amount = document.createElement("span");
      amount.textContent = value;
      line.append(strong, amount);
      stack.appendChild(line);
    });
    td.appendChild(stack);
    return td;
  }

  function renderFinancePayouts(payoutData = {}, estimateData = {}, paystackStatus = {}) {
    const connected = !!paystackStatus?.connected;
    if (el.financePayoutsDisconnected) el.financePayoutsDisconnected.classList.toggle("hidden", connected);
    if (el.financePayoutsContent) el.financePayoutsContent.classList.toggle("hidden", !connected);
    if (el.refreshPayoutsBtn) el.refreshPayoutsBtn.disabled = !connected;
    if (!connected) {
      if (el.financePayoutsBody) renderEmpty(el.financePayoutsBody, 6, "Connect Paystack in Settings to start receiving payouts.");
      return;
    }

    const payouts = Array.isArray(payoutData?.payouts) ? payoutData.payouts : [];
    const summary = payoutData?.summary || {};
    const thisMonth = summary?.thisMonth || { count: 0, totalZar: 0 };
    const lastPayout = payouts.find((row) => String(row?.status || "").toUpperCase() === "SUCCESS") || payouts[0] || null;
    const pendingPayout = estimateData?.pendingPayout || null;
    const pendingSummary = estimateData?.pendingSummary || {};
    const pendingCount = Number(pendingSummary?.count || 0);
    const estimate = Number(estimateData?.estimateZar || 0);
    const estimateCount = Number(estimateData?.transactionCount || 0);

    if (el.financePayoutsMeta) {
      el.financePayoutsMeta.textContent = "";
      el.financePayoutsMeta.hidden = true;
    }
    if (el.financeNextPayoutAmount) el.financeNextPayoutAmount.textContent = formatMoney(estimate);
    if (el.financeNextPayoutMeta) {
      const expected = estimateData?.expectedSettlementDate ? formatDateOnly(estimateData.expectedSettlementDate) : "-";
      if (pendingCount > 1) {
        const nextRef = pendingPayout?.paystackTransferCode || "No reference yet";
        el.financeNextPayoutMeta.textContent = `${formatCount(pendingCount)} pending Paystack settlements · next ${expected} · ${nextRef}`;
      } else if (pendingPayout) {
        el.financeNextPayoutMeta.textContent = `1 pending Paystack settlement · expected ${expected} · ${pendingPayout.paystackTransferCode || "No reference yet"}`;
      } else {
        el.financeNextPayoutMeta.textContent = estimate > 0 && estimateCount > 0
          ? `${formatCount(estimateCount)} recent Paystack gifts · expected ${expected}`
          : "No pending Paystack estimate yet";
      }
    }
    if (el.financeLastPayoutAmount) el.financeLastPayoutAmount.textContent = lastPayout ? formatMoney(lastPayout.netToChurchAmount || lastPayout.amountZar) : "R 0.00";
    if (el.financeLastPayoutMeta) {
      el.financeLastPayoutMeta.textContent = lastPayout
        ? `${String(lastPayout.status || "UNKNOWN")} · ${payoutDateLabel(lastPayout)} · Paystack fees ${formatMoney(lastPayout.providerFeeAmount || 0)} · ChurPay fees ${formatMoney(lastPayout.platformFeeAmount || 0)}`
        : "No settled payouts yet";
    }
    if (el.financeMonthPayoutAmount) el.financeMonthPayoutAmount.textContent = formatMoney(thisMonth.totalZar || 0);
    if (el.financeMonthPayoutMeta) el.financeMonthPayoutMeta.textContent = `${formatCount(thisMonth.count || 0)} payouts`;

    if (el.financePayoutsEmpty) el.financePayoutsEmpty.classList.toggle("hidden", payouts.length > 0);
    if (!payouts.length) {
      renderEmpty(el.financePayoutsBody, 6, "No payouts yet. Once a donation is collected and Paystack settles your account, payouts will appear here.");
      return;
    }

    renderRowsWithFragment(
      el.financePayoutsBody,
      payouts.map((payout) => {
        const tr = document.createElement("tr");
        tr.className = "clickable-row";
        tr.tabIndex = 0;
        tr.appendChild(createTableCell(payoutDateLabel(payout)));
        tr.appendChild(createPayoutAmountCell(payout));
        const statusTd = document.createElement("td");
        const statusMeta = payoutStatusMeta(payout.status);
        const statusBadge = createBadgeNode(statusMeta.className, statusMeta.label);
        if (statusMeta.title) statusBadge.title = statusMeta.title;
        statusTd.appendChild(statusBadge);
        tr.appendChild(statusTd);
        tr.appendChild(createTableCell([payout.bankName, payout.bankAccountLast4 ? `•••• ${payout.bankAccountLast4}` : ""].filter(Boolean).join(" · ") || "-"));
        tr.appendChild(createTableCell(payout.paystackTransferCode || "-"));
        const actionsTd = document.createElement("td");
        const viewBtn = document.createElement("button");
        viewBtn.className = "btn ghost";
        viewBtn.type = "button";
        viewBtn.textContent = "View";
        viewBtn.addEventListener("click", (event) => {
          event.stopPropagation();
          void openFinancePayoutDetail(payout.id);
        });
        actionsTd.appendChild(viewBtn);
        tr.appendChild(actionsTd);
        const open = () => void openFinancePayoutDetail(payout.id);
        tr.addEventListener("click", open);
        tr.addEventListener("keydown", (event) => {
          if (event.key === "Enter" || event.key === " ") {
            event.preventDefault();
            open();
          }
        });
        return tr;
      })
    );
  }

  async function loadFinancePayouts(paystackStatus = null) {
    renderSkeletonRows(el.financePayoutsBody, 6, 3);
    const [payoutData, estimateData, statusData] = await Promise.all([
      safeWorkspaceRequest(() => apiRequest("/api/admin/payouts" + buildQuery({
        status: el.adminPayoutStatusSelect?.value || "ALL",
        from: el.adminPayoutFromInput?.value || "",
        to: el.adminPayoutToInput?.value || "",
        limit: 50,
        offset: 0,
      })), {
        payouts: [],
        summary: { thisMonth: { count: 0, totalZar: 0 }, lastMonth: { count: 0, totalZar: 0 }, pending: { count: 0, totalZar: 0 } },
        meta: { count: 0, returned: 0, limit: 50, offset: 0 },
      }),
      safeWorkspaceRequest(() => apiRequest("/api/admin/payouts/next-estimate"), {
        estimateZar: 0,
        transactionCount: 0,
        expectedSettlementDate: null,
        nextPaystackSettlementCutoff: null,
      }),
      paystackStatus
        ? Promise.resolve(paystackStatus)
        : safeWorkspaceRequest(() => apiRequest("/api/churches/paystack/status"), { connected: false, bankAccountCandidates: [] }),
    ]);
    renderFinancePayouts(payoutData, estimateData, statusData);
  }

  function ensureFinancePayoutDialog() {
    let dialog = $("financePayoutDetailDialog");
    if (dialog) return dialog;
    dialog = document.createElement("dialog");
    dialog.id = "financePayoutDetailDialog";
    dialog.className = "confirm-dialog confirm-dialog-wide portal-form-dialog";
    const card = document.createElement("div");
    card.className = "confirm-card dialog-form portal-form-card";
    const head = document.createElement("div");
    head.className = "dialog-head portal-form-head";
    const title = document.createElement("h2");
    title.id = "financePayoutDetailTitle";
    title.textContent = "Payout details";
    const closeBtn = document.createElement("button");
    closeBtn.className = "btn icon dialog-close-btn";
    closeBtn.type = "button";
    closeBtn.setAttribute("aria-label", "Close");
    closeBtn.textContent = "\u2715";
    closeBtn.addEventListener("click", () => dialog.close());
    head.append(title, closeBtn);
    const body = document.createElement("div");
    body.id = "financePayoutDetailBody";
    body.className = "dialog-body portal-form-body";
    card.append(head, body);
    dialog.appendChild(card);
    document.body.appendChild(dialog);
    return dialog;
  }

  async function openFinancePayoutDetail(payoutId) {
    if (!payoutId) return;
    const dialog = ensureFinancePayoutDialog();
    const body = $("financePayoutDetailBody");
    if (body) body.replaceChildren(createEmptyStateNode("Loading payout details..."));
    if (typeof dialog.showModal === "function" && !dialog.open) dialog.showModal();
    try {
      const data = await apiRequest(`/api/admin/payouts/${encodeURIComponent(payoutId)}`);
      const payout = data?.payout || {};
      const transactions = Array.isArray(data?.transactions) ? data.transactions : [];
      const summary = document.createElement("div");
      summary.className = "finance-payout-detail-stats";
      [
        ["Status", payout.status || "UNKNOWN"],
        ["Gross processed", formatMoney(payout.grossProcessedAmount || payout.amountZar)],
        ["Paystack fees", formatMoney(payout.providerFeeAmount || 0)],
        ["ChurPay fees", formatMoney(payout.platformFeeAmount || 0)],
        ["Net paid", formatMoney(payout.netToChurchAmount || payout.amountZar)],
        ["Transactions", formatCount(transactions.length)],
      ].forEach(([label, value]) => {
        const card = document.createElement("article");
        card.className = "stat-card";
        const p = document.createElement("p");
        p.textContent = label;
        const h = document.createElement("h3");
        h.textContent = value;
        card.append(p, h);
        summary.appendChild(card);
      });
      const meta = document.createElement("p");
      meta.className = "meta-line";
      meta.textContent = [
        payoutDateLabel(payout),
        payout.bankName,
        payout.bankAccountLast4 ? `account ending ${payout.bankAccountLast4}` : "",
        payout.paystackTransferCode,
      ].filter(Boolean).join(" · ");
      const tableWrap = document.createElement("div");
      tableWrap.className = "table-wrap finance-table-wrap";
      const table = document.createElement("table");
      table.innerHTML =
        "<thead><tr><th>Date</th><th>Donor</th><th>Fund</th><th>Amount</th><th>ChurPay fee</th><th>Paystack fee</th><th>Net</th></tr></thead>";
      const tbody = document.createElement("tbody");
      if (!transactions.length) {
        renderEmpty(tbody, 7, "No transactions are linked to this payout yet.");
      } else {
        renderRowsWithFragment(
          tbody,
          transactions.map((tx) => {
            const tr = document.createElement("tr");
            tr.appendChild(createTableCell(formatDate(tx.createdAt)));
            tr.appendChild(createTableCell(tx.donorName || "Anonymous"));
            tr.appendChild(createTableCell(createTransactionFundNode(tx)));
            tr.appendChild(createTableCell(formatMoney(tx.amount)));
            tr.appendChild(createTableCell(formatMoney(tx.platformFee)));
            tr.appendChild(createTableCell(formatMoney(tx.providerFee || 0)));
            tr.appendChild(createTableCell(formatMoney(tx.netToChurch)));
            return tr;
          })
        );
      }
      table.appendChild(tbody);
      tableWrap.appendChild(table);
      body?.replaceChildren(summary, meta, tableWrap);
    } catch (err) {
      body?.replaceChildren(createEmptyStateNode(err.message || "Could not load payout details."));
    }
  }

  async function loadFinanceWorkspace() {
    updateFinanceHeroCopy();
    const advancedFinance = canUseAdvancedFinanceWorkspace();
    const churchPlusFinance = canUseChurchPlusFinanceWorkspace();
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
    if (advancedFinance) {
      renderSkeletonRows(el.financeExpensesBody, 4, 6);
      renderSkeletonRows(el.financeCashBody, 4, 6);
      renderSkeletonRows(el.financeCashDepositsBody, 4, 6);
      renderSkeletonRows(el.financeRecurringBody, 4, 6);
    }
    if (churchPlusFinance) {
      renderSkeletonRows(el.financePledgesBody, 4, 7);
      renderSkeletonRows(el.financeSection18aBody, 4, 5);
      renderSkeletonRows(el.financeExpenseAuditBody, 6, 4);
    }
    if (advancedFinance) {
      renderSkeletonRows(el.financeAnnualBody, 4, 4);
    }

    const [growthData, recentData, donorsData, expenseData, cashData, cashDepositData, recurringData, pledgeData, section18aData, annualData, auditData, paystackStatus] = await Promise.all([
      safeWorkspaceRequest(
        () => apiRequest("/api/admin/reports/digital-growth" + buildQuery({ weeks: state.financeWeeks || 12 })),
        { overview: {}, labels: {}, weeklyTrend: [] }
      ),
      safeWorkspaceRequest(
        () => apiRequest("/api/admin/dashboard/transactions/recent" + buildQuery({ limit: 8, offset: 0 })),
        { transactions: [], meta: { count: 0, returned: 0, limit: 8, offset: 0 } }
      ),
      loadFinanceDonors(),
      advancedFinance ? loadFinanceExpenses() : Promise.resolve({ expenses: [], meta: { count: 0, returned: 0, limit: 0, offset: 0 } }),
      advancedFinance ? loadFinanceCashGivings() : Promise.resolve({ cashGivings: [], meta: { count: 0, returned: 0, limit: 0, offset: 0 } }),
      advancedFinance ? loadFinanceCashDeposits() : Promise.resolve({ deposits: [], meta: { count: 0, returned: 0, limit: 0, offset: 0 } }),
      advancedFinance ? loadFinanceRecurring() : Promise.resolve({ recurringGivings: [], meta: { count: 0, returned: 0, limit: 0, offset: 0 } }),
      churchPlusFinance ? loadFinancePledges() : Promise.resolve({ pledges: [], summary: { active: 0, pledged: 0, received: 0, remaining: 0 }, meta: { count: 0, returned: 0, limit: 0, offset: 0 } }),
      churchPlusFinance ? loadFinanceSection18a() : Promise.resolve({ enabled: false, donors: [], summary: { donorCount: 0, totalAmount: 0, issuedCount: 0, unissuedCount: 0 }, meta: { count: 0, returned: 0, limit: 0, offset: 0 } }),
      advancedFinance ? loadFinanceAnnualSummary() : Promise.resolve({ summary: { income: 0, expenses: 0, net: 0, incomeCount: 0, expenseCount: 0 }, rows: [] }),
      churchPlusFinance ? loadFinanceExpenseAudit() : Promise.resolve({ logs: [], meta: { count: 0, returned: 0, limit: 0, offset: 0 } }),
      safeWorkspaceRequest(
        () => apiRequest("/api/churches/paystack/status"),
        { connected: false, bankAccountCandidates: [] }
      ),
    ]);

    renderFinanceWorkspace(growthData, recentData, paystackStatus);
    renderFinanceDonors(donorsData);
    if (advancedFinance) {
      renderFinanceExpenses(expenseData);
      renderFinanceCashGivings(cashData);
      renderFinanceCashDeposits(cashDepositData);
      renderFinanceRecurring(recurringData);
      renderFinanceAnnualSummary(annualData);
    }
    if (churchPlusFinance) {
      renderFinancePledges(pledgeData);
      renderFinanceSection18a(section18aData);
      renderFinanceExpenseAudit(auditData);
    }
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

  function cashDepositDefaultGivingRange(depositDateValue = isoTodayLocal()) {
    const depositIso = toDateInputValue(depositDateValue) || isoTodayLocal();
    const end = new Date(`${depositIso}T00:00:00`);
    if (Number.isNaN(end.getTime())) {
      return { start: isoTodayLocal(), end: isoTodayLocal() };
    }
    end.setDate(end.getDate() - end.getDay());
    const start = new Date(end);
    start.setDate(start.getDate() - 21);
    return { start: isoDateFromDate(start), end: isoDateFromDate(end) };
  }

  function applyCashDepositDefaultGivingRange({ force = false } = {}) {
    const depositDate = el.financeCashDepositDateInput?.value || isoTodayLocal();
    const range = cashDepositDefaultGivingRange(depositDate);
    if (el.financeCashDepositStartInput && (force || !el.financeCashDepositStartInput.value)) {
      el.financeCashDepositStartInput.value = range.start;
    }
    if (el.financeCashDepositEndInput && (force || !el.financeCashDepositEndInput.value)) {
      el.financeCashDepositEndInput.value = range.end;
    }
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

  function providerFeeTotalFrom(row = {}) {
    return Number(
      row.providerFeeTotal ??
      row.paystackFeeTotal ??
      row.gatewayFeeTotal ??
      row.paymentProviderFeeTotal ??
      row[["pay", "fastFeeTotal"].join("")] ??
      0
    );
  }

  function renderStatementTables(payload) {
    const byFund = payload?.breakdown?.byFund || [];
    const byMethod = payload?.breakdown?.byMethod || [];
    const expenseByCategory = payload?.expenses?.byCategory || [];
    const expenseRows = payload?.expenses?.rows || [];
    const importRows = payload?.statementImports?.rows || [];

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
            tr.appendChild(createTableCell(formatMoney(providerFeeTotalFrom(row))));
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
            tr.appendChild(createTableCell(formatMoney(providerFeeTotalFrom(row))));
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
        renderEmpty(el.statementExpenseRowsBody, 5, "No expenses recorded for this period.");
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
            note.textContent =
              [
                row?.category ? `Category: ${row.category}` : "",
                row?.reference ? `Reference: ${row.reference}` : "",
                row?.description ? `Description: ${row.description}` : "",
              ].filter(Boolean).join(" · ") || "Recorded expense";
            payeeTd.append(strong, note);
            tr.appendChild(payeeTd);
            tr.appendChild(createTableCell(formatMoney(row?.amount || 0)));
            tr.appendChild(createTableCell(Number(row?.vatAmount || 0) > 0 ? formatMoney(row.vatAmount) : "-"));
            tr.appendChild(createTableCell(labelizeToken(row?.source || "MANUAL")));
            tr.appendChild(createTableCell(formatDateOnly(row?.expenseDate || row?.createdAt)));
            return tr;
          })
        );
      }
    }

    if (el.statementImportRowsBody) {
      if (!importRows.length) {
        renderEmpty(el.statementImportRowsBody, 7, "No imported statement rows saved for this period yet.");
      } else {
        renderRowsWithFragment(
          el.statementImportRowsBody,
          importRows.map((row) => {
            const tr = document.createElement("tr");
            const statusMeta = statementImportStatusMeta(row);
            if (statusMeta.label === "Needs action") tr.classList.add("statement-import-row-needs-action");
            if (statusMeta.label === "Posted") tr.classList.add("statement-import-row-posted");
            if (statusMeta.label === "Duplicate") tr.classList.add("statement-import-row-duplicate");
            if (statusMeta.label === "Protected") tr.classList.add("statement-import-row-protected");
            const reason = row?.skipReason
              ? statementImportSkipLabel(row.skipReason)
              : statusMeta.label === "Posted"
                ? "Posted to the books"
                : "-";
            tr.appendChild(createTableCell(formatDateOnly(row?.statementDate)));
            tr.appendChild(createTableCell(createStatementImportDetailNode(row)));
            tr.appendChild(createTableCell(Number(row?.incomeAmount || 0) > 0 ? formatMoney(row.incomeAmount) : "-"));
            tr.appendChild(createTableCell(Number(row?.expenseAmount || 0) > 0 ? formatMoney(row.expenseAmount) : "-"));
            const statusTd = document.createElement("td");
            statusTd.appendChild(createBadgeNode(statusMeta.className, statusMeta.label));
            tr.appendChild(statusTd);
            tr.appendChild(createTableCell(reason));
            tr.appendChild(createTableCell(createStatementImportAllocationNode(row)));
            return tr;
          })
        );
      }
    }
  }

  function renderStatementReconciliation(payload) {
    const importRows = Array.isArray(payload?.statementImports?.rows) ? payload.statementImports.rows : [];
    const summary = payload?.statementImports?.summary || {};
    const postedCount = Number(summary.postedCount || 0);
    const duplicateCount = Number(summary.duplicateCount || 0);
    const postedTotal = Number(summary.postedTotal || 0);
    const postedIncomeTotal = Number(summary.postedIncomeTotal || 0);
    const postedExpenseTotal = Number(summary.postedExpenseTotal || 0);
    const duplicateTotal = Number(summary.duplicateTotal || 0);
    const safeSkippedTotal = Number(summary.safeSkippedTotal || 0);
    const skippedRows = importRows.filter((row) => String(row?.importStatus || "").toUpperCase() === "SKIPPED");
    const needsActionRows = skippedRows.filter((row) => !isProtectedStatementSkip(row));
    const needsActionCount = Number.isFinite(Number(summary.needsActionCount))
      ? Number(summary.needsActionCount || 0)
      : needsActionRows.length;
    const safeSkippedCount = Number.isFinite(Number(summary.safeSkippedCount))
      ? Number(summary.safeSkippedCount || 0)
      : Math.max(0, skippedRows.length - needsActionRows.length);
    const needsActionTotal = Number.isFinite(Number(summary.needsActionTotal))
      ? Number(summary.needsActionTotal || 0)
      : needsActionRows.reduce((sum, row) => sum + Math.max(Number(row?.incomeAmount || 0), Number(row?.expenseAmount || 0)), 0);

    if (el.statementReconciliationMeta) {
      el.statementReconciliationMeta.textContent = needsActionCount
        ? `${formatCount(needsActionCount)} imported row(s) need allocation before they affect the books.`
        : "Every imported row in this period is either posted, protected, or marked as duplicate.";
    }
    if (el.statementReconcilePosted) {
      const split = postedIncomeTotal || postedExpenseTotal
        ? ` · in ${formatMoney(postedIncomeTotal)} / out ${formatMoney(postedExpenseTotal)}`
        : "";
      el.statementReconcilePosted.textContent = `${formatCount(postedCount)} row${postedCount === 1 ? "" : "s"} · ${formatMoney(postedTotal)}${split}`;
    }
    if (el.statementReconcileNeedsAction) {
      el.statementReconcileNeedsAction.textContent = `${formatCount(needsActionCount)} · ${formatMoney(needsActionTotal)}`;
      el.statementReconcileNeedsAction.classList.toggle("danger-text", needsActionCount > 0);
    }
    if (el.statementReconcileDuplicates) {
      el.statementReconcileDuplicates.textContent = `${formatCount(duplicateCount)} row${duplicateCount === 1 ? "" : "s"} · ${formatMoney(duplicateTotal)}`;
    }
    if (el.statementReconcileSkipped) {
      el.statementReconcileSkipped.textContent = `${formatCount(safeSkippedCount)} row${safeSkippedCount === 1 ? "" : "s"} · ${formatMoney(safeSkippedTotal)}`;
    }
  }

  function buildStatementFeeNote(payload) {
    const summary = payload?.summary || {};
    const txCount = Number(summary.transactionCount || 0);
    if (txCount <= 0) return "";

    const feeTotal = Number(summary.feeTotal || 0);
    const providerFeeTotal = providerFeeTotalFrom(summary);
    if (feeTotal > 0 || providerFeeTotal > 0) return "";

    const byMethod = Array.isArray(payload?.breakdown?.byMethod) ? payload.breakdown.byMethod : [];
    const providers = byMethod
      .map((row) => String(row?.provider || "").trim().toLowerCase())
      .filter(Boolean);

    if (providers.length && providers.every((provider) => provider === "cash" || provider === "manual")) {
      return "This statement range contains cash/manual records only, so Paystack fees and ChurPay platform fees are R0.00.";
    }

    return "No Paystack fees or ChurPay platform fees were charged in this statement range.";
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
    if (el.statementTicketsProviderFeeTotal) el.statementTicketsProviderFeeTotal.textContent = formatMoney(providerFeeTotalFrom(ticketsRow));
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
    renderSkeletonRows(el.statementImportRowsBody, 7, 4);
    if (el.statementReconciliationMeta) el.statementReconciliationMeta.textContent = "Checking imported statement rows...";
    if (el.statementReconcilePosted) el.statementReconcilePosted.textContent = "Loading";
    if (el.statementReconcileNeedsAction) {
      el.statementReconcileNeedsAction.textContent = "Loading";
      el.statementReconcileNeedsAction.classList.remove("danger-text");
    }
    if (el.statementReconcileDuplicates) el.statementReconcileDuplicates.textContent = "Loading";
    if (el.statementReconcileSkipped) el.statementReconcileSkipped.textContent = "Loading";

    readStatementFiltersFromInputs();
    const query = statementQueryFromFilters(state.statementFilters);
    query.limit = 5000;
    const data = await apiRequest("/api/admin/statements/summary" + buildQuery(query));

    const summary = data?.summary || {};
    const expenseSummary = data?.expenses?.summary || {};
    const importSummary = data?.statementImports?.summary || {};
    if (el.statementDonationTotal) el.statementDonationTotal.textContent = formatMoney(summary.donationTotal || 0);
    if (el.statementFeeTotal) el.statementFeeTotal.textContent = formatMoney(summary.feeTotal || 0);
    if (el.statementProviderFeeTotal) el.statementProviderFeeTotal.textContent = formatMoney(providerFeeTotalFrom(summary));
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
    if (el.statementImportRowsMeta) {
      el.statementImportRowsMeta.textContent = `${formatCount(importSummary.postedCount || 0)} posted, ${formatCount(importSummary.skippedCount || 0)} skipped, and ${formatCount(importSummary.duplicateCount || 0)} duplicate row(s). Not posted total: ${formatMoney(importSummary.notPostedTotal || 0)}.`;
    }

    renderStatementTables(data);
    renderStatementReconciliation(data);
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

  async function createProject(payload) {
    return apiRequest("/api/admin/projects", {
      method: "POST",
      body: payload,
    });
  }

  async function patchProject(projectId, payload) {
    return apiRequest(`/api/admin/projects/${encodeURIComponent(projectId)}`, {
      method: "PATCH",
      body: payload,
    });
  }

  async function createJob(payload) {
    return apiRequest("/api/admin/jobs", {
      method: "POST",
      body: payload,
    });
  }

  async function patchJob(jobId, payload) {
    return apiRequest(`/api/admin/jobs/${encodeURIComponent(jobId)}`, {
      method: "PATCH",
      body: payload,
    });
  }

  function dateInputValue(value) {
    if (!value) return "";
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return "";
    return date.toISOString().slice(0, 10);
  }

  function formatProjectTargetAmount(value) {
    const amount = Number(value || 0);
    return Number.isFinite(amount) && amount > 0 ? formatMoney(amount) : "Open-ended";
  }

  function buildProjectPayloadFromForm() {
    const title = String(el.projectTitleInput?.value || "").trim();
    const fundId = String(el.projectFundSelect?.value || "").trim();
    const targetAmount = Number(el.projectTargetInput?.value || 0);
    const coverImageUrl = String(el.projectCoverImageInput?.value || "").trim();
    const imageUrls = getProjectImageUrls();
    const summary = String(el.projectSummaryInput?.value || "").trim();
    const story = String(el.projectStoryInput?.value || "").trim();
    const isPublic = !!el.projectPublicInput?.checked;
    const endsAt = String(el.projectEndsAtInput?.value || "").trim();
    if (!title) throw new Error("Project title is required");
    if (!fundId) throw new Error("Select a project fund");
    if (!summary) throw new Error("Project summary is required");
    assertProjectImagePayloadFits(imageUrls);
    return {
      title,
      fundId,
      targetAmount: Number.isFinite(targetAmount) ? targetAmount : 0,
      coverImageUrl: imageUrls[0] || coverImageUrl || undefined,
      imageUrls,
      summary,
      story: story || undefined,
      endsAt: endsAt || undefined,
      visibility: isPublic ? "PUBLIC" : "CHURCH",
    };
  }

  function buildJobPayloadFromForm() {
    const title = String(el.adminJobTitleInput?.value || "").trim();
    const employmentType = String(el.adminJobEmploymentTypeSelect?.value || "FULL_TIME").trim();
    const location = String(el.adminJobLocationInput?.value || "").trim();
    const department = String(el.adminJobDepartmentInput?.value || "").trim();
    const summary = String(el.adminJobSummaryInput?.value || "").trim();
    const description = String(el.adminJobDescriptionInput?.value || "").trim();
    const requirements = String(el.adminJobRequirementsInput?.value || "").trim();
    const applicationUrl = String(el.adminJobApplicationUrlInput?.value || "").trim();
    const applicationEmail = String(el.adminJobApplicationEmailInput?.value || "").trim();
    const expiresAt = String(el.adminJobExpiresAtInput?.value || "").trim();
    if (!title) throw new Error("Role title is required");
    if (!description) throw new Error("Role description is required");
    if (!applicationUrl && !applicationEmail) throw new Error("Add an application email or link");
    return {
      title,
      employmentType,
      location: location || undefined,
      department: department || undefined,
      summary: summary || undefined,
      description,
      requirements: requirements || undefined,
      applicationUrl: applicationUrl || undefined,
      applicationEmail: applicationEmail || undefined,
      expiresAt: expiresAt || undefined,
    };
  }

  function resetJobForm() {
    state.jobEditingId = "";
    if (el.adminJobIdInput) el.adminJobIdInput.value = "";
    if (el.createJobForm) el.createJobForm.reset();
    if (el.adminJobEmploymentTypeSelect) el.adminJobEmploymentTypeSelect.value = "FULL_TIME";
    if (el.createJobBtn) el.createJobBtn.textContent = "Submit job";
  }

  function openJobForEdit(jobId) {
    const job = state.jobs.find((item) => String(item.id) === String(jobId));
    if (!job) {
      toast("Job not found.", "error");
      return;
    }
    state.jobEditingId = job.id;
    if (el.adminJobIdInput) el.adminJobIdInput.value = job.id || "";
    if (el.adminJobTitleInput) el.adminJobTitleInput.value = job.title || "";
    if (el.adminJobEmploymentTypeSelect) el.adminJobEmploymentTypeSelect.value = job.employmentType || "FULL_TIME";
    if (el.adminJobLocationInput) el.adminJobLocationInput.value = job.location || "";
    if (el.adminJobDepartmentInput) el.adminJobDepartmentInput.value = job.department || "";
    if (el.adminJobSummaryInput) el.adminJobSummaryInput.value = job.summary || "";
    if (el.adminJobDescriptionInput) el.adminJobDescriptionInput.value = job.description || "";
    if (el.adminJobRequirementsInput) el.adminJobRequirementsInput.value = job.requirements || "";
    if (el.adminJobApplicationUrlInput) el.adminJobApplicationUrlInput.value = job.applicationUrl || "";
    if (el.adminJobApplicationEmailInput) el.adminJobApplicationEmailInput.value = job.applicationEmail || "";
    if (el.adminJobExpiresAtInput) el.adminJobExpiresAtInput.value = dateInputValue(job.expiresAt);
    if (el.createJobBtn) el.createJobBtn.textContent = "Save job";
    el.createJobForm?.scrollIntoView({ behavior: "smooth", block: "start" });
    toast("Job opened for edits. Saving sends it back for Super review.", "info");
  }

  function resetProjectForm() {
    state.projectEditingId = "";
    if (el.createProjectForm) el.createProjectForm.reset();
    if (el.projectPublicInput) el.projectPublicInput.checked = true;
    if (el.projectCoverFileInput) el.projectCoverFileInput.value = "";
    if (el.projectGalleryInput) el.projectGalleryInput.value = "";
    if (el.projectImageHelp) el.projectImageHelp.textContent = "Add up to 6 clear pictures. ChurPay optimizes uploads before publishing.";
    if (el.createProjectBtn) el.createProjectBtn.textContent = "Submit project";
    syncProjectImagePreview();
  }

  function openProjectForEdit(projectId) {
    const project = state.projects.find((item) => String(item.id) === String(projectId));
    if (!project) {
      toast("Project not found.", "error");
      return;
    }
    const status = String(project.status || "").toUpperCase();
    if (["APPROVED", "ARCHIVED"].includes(status)) {
      toast("Approved projects are locked. Submit a new project if details change.", "info");
      return;
    }
    state.projectEditingId = project.id;
    if (el.projectTitleInput) el.projectTitleInput.value = project.title || "";
    if (el.projectFundSelect) el.projectFundSelect.value = project.fundId || "";
    if (el.projectTargetInput) el.projectTargetInput.value = Number(project.targetAmount || 0) ? String(project.targetAmount) : "";
    if (el.projectEndsAtInput) el.projectEndsAtInput.value = dateInputValue(project.endsAt);
    setProjectImageUrls([project.coverImageUrl, ...(Array.isArray(project.imageUrls) ? project.imageUrls : [])].filter(Boolean));
    if (el.projectSummaryInput) el.projectSummaryInput.value = project.summary || "";
    if (el.projectStoryInput) el.projectStoryInput.value = project.story || "";
    if (el.projectPublicInput) el.projectPublicInput.checked = String(project.visibility || "PUBLIC").toUpperCase() === "PUBLIC";
    if (el.createProjectBtn) el.createProjectBtn.textContent = "Save project";
    el.createProjectForm?.scrollIntoView({ behavior: "smooth", block: "start" });
    toast("Project opened for edits. Save to send it back as pending.", "info");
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

  async function onCreateProjectSubmit(event) {
    event.preventDefault();
    const editing = !!state.projectEditingId;
    setBusy(el.createProjectBtn, true, editing ? "Saving..." : "Submitting...", editing ? "Save project" : "Submit project");
    try {
      const payload = buildProjectPayloadFromForm();
      if (editing) {
        await patchProject(state.projectEditingId, payload);
      } else {
        await createProject(payload);
      }
      resetProjectForm();
      await loadProjects();
      toast(editing ? "Project saved and sent back as pending." : "Project submitted for Super approval.", "success");
    } catch (err) {
      if (err.status === 401) return;
      toast(err.message || "Could not submit project.", "error");
    } finally {
      setBusy(el.createProjectBtn, false, editing ? "Saving..." : "Submitting...", state.projectEditingId ? "Save project" : "Submit project");
    }
  }

  async function onCreateJobSubmit(event) {
    event.preventDefault();
    const editing = !!state.jobEditingId;
    setBusy(el.createJobBtn, true, editing ? "Saving..." : "Submitting...", editing ? "Save job" : "Submit job");
    try {
      const payload = buildJobPayloadFromForm();
      if (editing) {
        await patchJob(state.jobEditingId, payload);
      } else {
        await createJob(payload);
      }
      resetJobForm();
      await loadJobs();
      toast(editing ? "Job saved and sent back for Super review." : "Job submitted for Super review.", "success");
    } catch (err) {
      if (err.status === 401) return;
      toast(err.message || "Could not submit job.", "error");
    } finally {
      setBusy(el.createJobBtn, false, editing ? "Saving..." : "Submitting...", state.jobEditingId ? "Save job" : "Submit job");
    }
  }

  async function handleJobsAction(event) {
    const button = event.target.closest("button[data-action][data-id]");
    if (!button) return;
    const action = button.dataset.action;
    const jobId = button.dataset.id;
    const job = state.jobs.find((item) => String(item.id || "") === String(jobId || ""));
    if (!job) return;
    if (action === "edit-job") {
      openJobForEdit(jobId);
      return;
    }
    if (action === "share-job") {
      const link = publicJobUrl(job);
      if (!link) {
        toast("This job is not public yet.", "info");
        return;
      }
      await copyToClipboard(link, "Job link copied for sharing.");
      return;
    }
    if (action === "close-job") {
      const ok = await confirmAction({
        title: "Close job advert?",
        body: "This removes the job from the public jobs page.",
        okLabel: "Close job",
      });
      if (!ok) return;
      try {
        setBusy(button, true, "Closing...", "Close");
        await patchJob(jobId, { action: "CLOSE" });
        await loadJobs();
        toast("Job closed.", "success");
      } catch (err) {
        if (err.status === 401) return;
        toast(err.message || "Could not close job.", "error");
      } finally {
        setBusy(button, false, "Closing...", "Close");
      }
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
    await Promise.all([loadTotals(), loadDashboardTransactions(), loadTransactions(), loadFinanceCashGivings()]);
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
    await Promise.all([loadTotals(), loadDashboardTransactions(), loadTransactions(), loadFinanceCashGivings()]);
  }

  async function confirmAllCashGivings() {
    const pendingCount = Number(state.financeCashMeta?.count || state.financeCashRows?.length || 0);
    if (pendingCount <= 0) {
      toast("There are no pending cash records to confirm.", "info");
      return;
    }

    const confirmed = await confirmAction({
      title: "Accept all cash records",
      body: `Accept all ${formatCount(pendingCount)} pending cash records? They will become trusted finance records for statements and reconciliation.`,
      okLabel: "Accept all",
    });
    if (!confirmed) return;

    setBusy(el.confirmAllCashGivingsBtn, true, "Accepting...", "Accept all");
    try {
      const data = await apiRequest("/api/admin/cash-givings/bulk/confirm", { method: "POST", body: {} });
      const count = Number(data?.count || 0);
      toast(count ? `${formatCount(count)} cash records accepted.` : "No cash records needed accepting.", "success");
      await Promise.all([loadTotals(), loadDashboardTransactions(), loadTransactions(), loadFinanceCashGivings()]);
    } finally {
      setBusy(el.confirmAllCashGivingsBtn, false, "Accepting...", "Accept all");
    }
  }

  async function rejectAllCashGivings() {
    const pendingCount = Number(state.financeCashMeta?.count || state.financeCashRows?.length || 0);
    if (pendingCount <= 0) {
      toast("There are no pending cash records to reject.", "info");
      return;
    }

    const note = await promptAction({
      title: "Reject all cash records",
      body: "Add the reason that should be saved on every rejected cash record.",
      label: "Reason",
      placeholder: "e.g. Duplicate batch, wrong service dates, test records",
      value: "",
      okLabel: "Continue",
      cancelLabel: "Cancel",
      okVariant: "danger",
      inputType: "text",
    });
    if (note === null) return;
    const trimmed = String(note || "").trim();
    if (!trimmed) {
      toast("A reason is required to reject all.", "error");
      return;
    }

    const confirmed = await confirmAction({
      title: "Reject all cash records",
      body: `Reject all ${formatCount(pendingCount)} pending cash records with this reason: "${trimmed}"?`,
      okLabel: "Reject all",
      okVariant: "danger",
    });
    if (!confirmed) return;

    setBusy(el.rejectAllCashGivingsBtn, true, "Rejecting...", "Reject all");
    try {
      const data = await apiRequest("/api/admin/cash-givings/bulk/reject", { method: "POST", body: { note: trimmed } });
      const count = Number(data?.count || 0);
      toast(count ? `${formatCount(count)} cash records rejected.` : "No cash records needed rejecting.", "success");
      await Promise.all([loadTotals(), loadDashboardTransactions(), loadTransactions(), loadFinanceCashGivings()]);
    } finally {
      setBusy(el.rejectAllCashGivingsBtn, false, "Rejecting...", "Reject all");
    }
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

  function buildProjectShareUrl(project) {
    const joinCode = String(state.church?.joinCode || "").trim().toUpperCase();
    if (!joinCode) return "";
    const params = new URLSearchParams();
    const fundCode = String(project?.fundCode || "").trim();
    const slug = String(project?.slug || "").trim();
    if (fundCode) params.set("fund", fundCode);
    if (slug) params.set("project", slug);
    const qs = params.toString();
    return `https://churpay.com/g/${encodeURIComponent(joinCode)}${qs ? `?${qs}` : ""}`;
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
    if (["ACTIVE", "CONFIRMED", "DONE", "SENT", "PAID", "COMPLETED", "SERVED", "LOW", "PUBLISHED"].includes(key)) return "paid";
    if (["OPEN", "BOOKED", "TRIALING", "PENDING", "QUEUED", "DRAFT", "IN_PROGRESS", "ASSIGNED", "NEW", "MEDIUM", "HIGH"].includes(key)) {
      return "pending";
    }
    if (["CANCELLED", "CANCELED", "INACTIVE", "DISABLED", "PAUSED"].includes(key)) return "inactive";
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
      if (nextAction === "PAYSTACK_CHECKOUT") label = "Continue activation";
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

  async function verifyGrowthCheckoutFromLocation() {
    const params = new URLSearchParams(window.location.search || "");
    const growthResult = String(params.get("growth") || "").trim().toLowerCase();
    const paymentIntentId = String(params.get("pi") || "").trim();
    if (growthResult !== "success" || !paymentIntentId) return;

    try {
      await apiRequest(`/api/payment-intents/${encodeURIComponent(paymentIntentId)}`);
      await loadGrowthSubscription();
      toast("Growth payment confirmed.", "success", 4200);
    } catch (err) {
      toast(err?.message || "Could not confirm Growth payment yet. Please refresh status.", "info", 5200);
    } finally {
      params.delete("growth");
      params.delete("pi");
      params.delete("mp");
      const nextSearch = params.toString();
      const nextUrl = `${window.location.pathname}${nextSearch ? `?${nextSearch}` : ""}`;
      window.history.replaceState({ tab: state.currentTab }, "", nextUrl);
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
      el.operationsEventPosterHelp.textContent = "Hosted event logo or poster URL will be used on tickets and event pages.";
    } else {
      el.operationsEventPosterHelp.textContent = "No event logo or poster uploaded yet.";
    }

    if (!previewSrc) {
      el.operationsEventPosterPreview.className = "operations-event-poster-preview empty-state";
      el.operationsEventPosterPreview.textContent = "No event logo or poster uploaded yet.";
      return;
    }

    el.operationsEventPosterPreview.className = "operations-event-poster-preview";
    const img = document.createElement("img");
    img.src = previewSrc;
    img.alt = "Event logo or poster preview";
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
    if (el.operationsEventSeatingModeSelect) el.operationsEventSeatingModeSelect.value = "GENERAL";
    if (el.operationsEventSeatingSectionInput) el.operationsEventSeatingSectionInput.value = "";
    if (el.operationsEventSeatingRowsInput) el.operationsEventSeatingRowsInput.value = "";
    if (el.operationsEventSeatingSeatsPerRowInput) el.operationsEventSeatingSeatsPerRowInput.value = "";
    if (el.operationsEventSeatingAutoAssignInput) el.operationsEventSeatingAutoAssignInput.checked = true;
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
    if (el.operationsEventSeatingModeSelect) el.operationsEventSeatingModeSelect.value = String(row?.seatingMode || "GENERAL").toUpperCase() === "ASSIGNED" ? "ASSIGNED" : "GENERAL";
    if (el.operationsEventSeatingSectionInput) el.operationsEventSeatingSectionInput.value = String(row?.seatingSectionName || "").trim();
    if (el.operationsEventSeatingRowsInput) el.operationsEventSeatingRowsInput.value = row?.seatingRows == null ? "" : String(row.seatingRows);
    if (el.operationsEventSeatingSeatsPerRowInput) {
      el.operationsEventSeatingSeatsPerRowInput.value = row?.seatingSeatsPerRow == null ? "" : String(row.seatingSeatsPerRow);
    }
    if (el.operationsEventSeatingAutoAssignInput) el.operationsEventSeatingAutoAssignInput.checked = row?.seatingAutoAssign !== false;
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
    const seatingMode = String(el.operationsEventSeatingModeSelect?.value || "GENERAL").trim().toUpperCase() === "ASSIGNED" ? "ASSIGNED" : "GENERAL";
    const seatingSectionName = String(el.operationsEventSeatingSectionInput?.value || "").trim();
    const seatingRowsValue = String(el.operationsEventSeatingRowsInput?.value || "").trim();
    const seatingSeatsPerRowValue = String(el.operationsEventSeatingSeatsPerRowInput?.value || "").trim();
    const seatingAutoAssign = el.operationsEventSeatingAutoAssignInput?.checked !== false;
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
      throw new Error("Seats/chairs available must be a whole number greater than zero.");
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
    const seatingRows =
      seatingRowsValue === ""
        ? null
        : Number.isInteger(Number(seatingRowsValue)) && Number(seatingRowsValue) > 0
          ? Number(seatingRowsValue)
          : NaN;
    const seatingSeatsPerRow =
      seatingSeatsPerRowValue === ""
        ? null
        : Number.isInteger(Number(seatingSeatsPerRowValue)) && Number(seatingSeatsPerRowValue) > 0
          ? Number(seatingSeatsPerRowValue)
          : NaN;
    if (Number.isNaN(seatingRows) || Number.isNaN(seatingSeatsPerRow)) {
      throw new Error("Assigned seating rows and seats per row must be whole numbers.");
    }
    if (seatingMode === "ASSIGNED" && (!seatingRows || !seatingSeatsPerRow)) {
      throw new Error("Assigned seating needs rows and seats per row.");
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
        seatingMode,
        seatingSectionName: seatingMode === "ASSIGNED" ? seatingSectionName || "General" : null,
        seatingRows: seatingMode === "ASSIGNED" ? seatingRows : null,
        seatingSeatsPerRow: seatingMode === "ASSIGNED" ? seatingSeatsPerRow : null,
        seatingAutoAssign,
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
        reject(new Error("Could not read the image."));
      };
      image.src = objectUrl;
    });
  }

  async function compressOperationsEventPosterFile(file) {
    if (!(file instanceof File)) throw new Error("Choose an image file first.");
    if (file.size > EVENT_POSTER_SOURCE_MAX_BYTES) {
      throw new Error("Event logo or poster image must be 20MB or smaller.");
    }

    const image = await loadImageElementFromFile(file);
    const canvas = document.createElement("canvas");
    const context = canvas.getContext("2d");
    if (!context) {
      throw new Error("This browser cannot prepare the event image.");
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

    throw new Error("This event image is too large to upload here. Use an image URL or a smaller image.");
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
        posterWarning: `Uploaded ${file.name}. ChurPay optimized it for this event and its tickets.`,
      });
      toast("Event image ready.", "success");
    } catch (err) {
      setOperationsEventEditorState({
        posterDataUrl: "",
        posterUploadName: file.name,
        posterTooLarge: true,
        posterWarning: err?.message || "Could not prepare the event image.",
      });
      toast(err?.message || "Could not prepare the event image.", "error");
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

  function getOperationsEventFilters() {
    return {
      search: String(el.operationsEventsSearchInput?.value || state.operationsEventFilters?.search || "").trim(),
      status: String(el.operationsEventsStatusFilter?.value || state.operationsEventFilters?.status || "").trim().toUpperCase(),
      ticketMode: String(el.operationsEventsTicketFilter?.value || state.operationsEventFilters?.ticketMode || "").trim().toUpperCase(),
    };
  }

  function filterOperationsEventRows(rows = []) {
    const filters = getOperationsEventFilters();
    state.operationsEventFilters = filters;
    return rows.filter((row) => {
      const status = normalizeOperationsEventStatus(row?.status);
      const isTicketed = row?.isTicketed === true;
      if (filters.status && status !== filters.status) return false;
      if (filters.ticketMode === "TICKETED" && !isTicketed) return false;
      if (filters.ticketMode === "FREE" && isTicketed) return false;
      if (filters.search) {
        const haystack = [
          row?.title,
          row?.venue,
          row?.campusName,
          row?.campusCode,
          row?.description,
        ]
          .filter(Boolean)
          .join(" ")
          .toLowerCase();
        if (!haystack.includes(filters.search.toLowerCase())) return false;
      }
      return true;
    });
  }

  function renderOperationsEvents(eventsData) {
    const rows = Array.isArray(eventsData?.events) ? eventsData.events : [];
    state.operationsEventRows = rows;
    const filteredRows = filterOperationsEventRows(rows);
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
      } else if (filteredRows.length !== rows.length) {
        el.operationsEventsMeta.textContent = `Showing ${formatCount(filteredRows.length)} of ${formatCount(rows.length)} event(s).`;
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
      } else if (!filteredRows.length) {
        renderEmpty(el.operationsEventsBody, 6, "No events match these filters.");
      } else {
        renderRowsWithFragment(
          el.operationsEventsBody,
          filteredRows.slice(0, 50).map((row) => {
            const tr = document.createElement("tr");
            const rowStatus = normalizeOperationsEventStatus(row?.status);
            const deskEligible = rowStatus === "PUBLISHED" && String(row?.endsAt || row?.startsAt || "") >= todayIso;
            const shareEligible = rowStatus === "PUBLISHED" && !!buildOperationsPublicEventRegistrationUrl(row);
            const titleTd = document.createElement("td");
            const eventTitleWrap = document.createElement("div");
            eventTitleWrap.className = "operations-event-title-cell";
            const posterSrc = String(row?.posterDataUrl || row?.posterUrl || "").trim();
            if (posterSrc) {
              const posterImg = document.createElement("img");
              posterImg.className = "operations-event-thumb";
              posterImg.src = posterSrc;
              posterImg.alt = `${row?.title || "Event"} poster`;
              posterImg.loading = "lazy";
              eventTitleWrap.appendChild(posterImg);
            } else {
              const posterPlaceholder = document.createElement("div");
              posterPlaceholder.className = "operations-event-thumb-placeholder";
              posterPlaceholder.textContent = "EV";
              eventTitleWrap.appendChild(posterPlaceholder);
            }
            const eventTitleCopy = document.createElement("div");
            const eventTitle = document.createElement("div");
            eventTitle.className = "operations-event-title-text";
            eventTitle.textContent = row?.title || "Event";
            const note = document.createElement("div");
            note.className = "table-note";
            note.textContent = row?.campusName || row?.campusCode || "Main / Unassigned";
            eventTitleCopy.append(eventTitle, note);
            eventTitleWrap.appendChild(eventTitleCopy);
            titleTd.appendChild(eventTitleWrap);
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
            if (String(row?.seatingMode || "GENERAL").toUpperCase() === "ASSIGNED") {
              const seatingNote = document.createElement("div");
              seatingNote.className = "table-note";
              seatingNote.textContent = `Assigned seats · ${String(row?.seatingSectionName || "General").trim() || "General"} · ${formatCount(
                row?.seatingRows || 0
              )}x${formatCount(row?.seatingSeatsPerRow || 0)}`;
              soldTd.appendChild(seatingNote);
            }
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

  function renderCommunicationsBroadcasts(broadcastsData, audiencesData, templatesData) {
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

  function renderMessagingUsage(usageData) {
    state.communicationsMessagingUsage = usageData || null;
    const allowance = usageData?.allowance == null ? null : Number(usageData.allowance || 0);
    const used = usageData?.used || {};
    const total = Number(used.totalBillable || 0);
    const overage = usageData?.overage || {};
    const allowanceLabel = allowance == null ? "Unlimited" : formatCount(allowance);
    if (el.communicationsMessagingUsageTitle) {
      el.communicationsMessagingUsageTitle.textContent = `${formatCount(total)} / ${allowanceLabel} billable units`;
    }
    if (el.communicationsMessagingUsageMeta) {
      const overageAmount = Number(overage.amountZar || 0);
      el.communicationsMessagingUsageMeta.textContent = overageAmount > 0
        ? `Overage: ${formatCount(overage.units || 0)} units = ${formatMoney(overageAmount)}.`
        : `${usageData?.tier || "STARTER"} allowance. In-app messages do not count against the allowance.`;
    }
    if (el.communicationsMessagingUsageBreakdown) {
      el.communicationsMessagingUsageBreakdown.innerHTML = "";
      [
        `WhatsApp utility ${formatCount(used.whatsappUtility || 0)}`,
        `WhatsApp marketing ${formatCount(used.whatsappMarketing || 0)}`,
        `SMS ${formatCount(used.sms || 0)}`,
        `In-app ${formatCount(used.inApp || 0)}`,
      ].forEach((label) => {
        const chip = document.createElement("span");
        chip.className = "badge pending";
        chip.textContent = label;
        el.communicationsMessagingUsageBreakdown.appendChild(chip);
      });
    }
    syncBroadcastUsageEstimate();
  }

  async function loadMessagingUsage() {
    const data = await safeWorkspaceRequest(() => apiRequest("/api/admin/messaging/usage"), {
      periodMonth: "",
      tier: "STARTER",
      allowance: 200,
      used: {},
      overage: {},
      thresholdsHit: [],
    });
    renderMessagingUsage(data);
    return data;
  }

  function renderStars(count) {
    const n = Math.max(0, Math.min(5, Math.round(Number(count || 0))));
    if (!n) return "— no services this month —";
    return "★".repeat(n) + "☆".repeat(5 - n);
  }

  function formatVolunteerMonthLabel(month) {
    const match = String(month || "").match(/^(\d{4})-(\d{2})$/);
    if (!match) return "This month";
    const date = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, 1));
    if (Number.isNaN(date.getTime())) return "This month";
    return new Intl.DateTimeFormat("en-ZA", { month: "long", year: "numeric" }).format(date);
  }

  function appendVolunteerPersonRow(parent, label, person) {
    const wrap = document.createElement("div");
    wrap.className = "volunteer-person-row";
    const heading = document.createElement("p");
    heading.className = "meta-line";
    heading.textContent = label;
    wrap.appendChild(heading);

    const name = document.createElement("h4");
    name.textContent = person ? `${person.name || "Volunteer"}${person.position ? ` · ${person.position}` : ""}` : `— no ${label.toLowerCase()} —`;
    wrap.appendChild(name);

    const meta = document.createElement("p");
    meta.className = "meta-line";
    meta.textContent = person ? `${renderStars(person.stars)} · ${formatCount(person.checkins || 0)}/${formatCount(person.totalServices || 0)} services` : "Add this person when team management is enabled.";
    wrap.appendChild(meta);
    if (person?.termId) {
      const termMeta = document.createElement("p");
      termMeta.className = "meta-line";
      termMeta.textContent = `Joined ${formatDateOnly(person.startDate)} · ${formatCount(person.termLengthMonths || 12)} month term · ends ${formatDateOnly(person.endDate)}`;
      wrap.appendChild(termMeta);
      const termsStatus = String(person.memberTermsStatus || "NOT_REQUIRED").trim().toUpperCase();
      if (termsStatus) {
        const termsLine = document.createElement("div");
        termsLine.className = "volunteer-terms-status-line";
        const termsChip = document.createElement("span");
        termsChip.className = `volunteer-terms-chip ${
          termsStatus === "ACCEPTED" ? "accepted" : termsStatus === "DECLINED" ? "declined" : termsStatus === "PENDING" ? "pending" : "not-required"
        }`;
        termsChip.textContent =
          termsStatus === "ACCEPTED"
            ? "Terms accepted"
            : termsStatus === "DECLINED"
              ? "Terms declined"
              : termsStatus === "PENDING"
                ? "Terms pending"
                : "Terms not required";
        termsLine.appendChild(termsChip);
        if (termsStatus === "ACCEPTED" && person.memberTermsAcceptedAt) {
          const acceptedAt = document.createElement("span");
          acceptedAt.className = "meta-line";
          acceptedAt.textContent = formatDateOnly(person.memberTermsAcceptedAt);
          termsLine.appendChild(acceptedAt);
        }
        wrap.appendChild(termsLine);
      }
      const actions = document.createElement("div");
      actions.className = "volunteer-person-actions";
      const performanceBtn = document.createElement("button");
      performanceBtn.className = "btn ghost danger";
      performanceBtn.type = "button";
      performanceBtn.dataset.volunteerTermEnd = person.termId;
      performanceBtn.dataset.endReason = "NON_RENEWED";
      performanceBtn.textContent = "Remove: performance";
      const churchBtn = document.createElement("button");
      churchBtn.className = "btn ghost danger";
      churchBtn.type = "button";
      churchBtn.dataset.volunteerTermEnd = person.termId;
      churchBtn.dataset.endReason = "ENDED";
      churchBtn.textContent = "No longer church";
      actions.append(performanceBtn, churchBtn);
      wrap.appendChild(actions);
    }
    parent.appendChild(wrap);
  }

  function renderVolunteerTeamCard(team) {
    const card = document.createElement("article");
    card.className = "volunteer-team-card";
    card.dataset.ministryId = team.id || "";
    const head = document.createElement("div");
    head.className = "volunteer-team-head";
    const titleWrap = document.createElement("div");
    const title = document.createElement("h3");
    title.textContent = team.name || "Ministry";
    titleWrap.appendChild(title);
    const sub = document.createElement("p");
    sub.className = "meta-line";
    sub.textContent = `${formatCount(team.totalMembers || 0)} active · team avg ${Number(team.avgStars || 0).toFixed(1)} / 5`;
    titleWrap.appendChild(sub);
    const badge = document.createElement("span");
    badge.className = "count-pill";
    badge.textContent = formatCount(team.totalMembers || 0);
    head.appendChild(titleWrap);
    head.appendChild(badge);
    card.appendChild(head);

    const leadership = document.createElement("div");
    leadership.className = "volunteer-leadership-grid";
    appendVolunteerPersonRow(leadership, "Leader", team.leader);
    appendVolunteerPersonRow(leadership, "Deputy", team.deputy);
    card.appendChild(leadership);

    const members = Array.isArray(team.members) ? team.members : [];
    const list = document.createElement("div");
    list.className = "volunteer-member-stack";
    if (!members.length) {
      list.appendChild(createEmptyStateNode("No team members yet."));
    } else {
      members.slice(0, 6).forEach((member) => appendVolunteerPersonRow(list, member.position || "Member", member));
      if (members.length > 6) {
        const more = document.createElement("p");
        more.className = "meta-line";
        more.textContent = `${formatCount(members.length - 6)} more member(s)`;
        list.appendChild(more);
      }
    }
    card.appendChild(list);

    const footer = document.createElement("div");
    footer.className = "volunteer-team-actions";
    const addBtn = document.createElement("button");
    addBtn.className = "btn ghost";
    addBtn.type = "button";
    addBtn.dataset.volunteerTeamPick = team.id || "";
    addBtn.textContent = "Add member";
    footer.appendChild(addBtn);
    card.appendChild(footer);
    return card;
  }

  function updateVolunteerRoleOptions() {
    if (!el.volunteerRoleSelect) return;
    const ministryId = String(el.volunteerMinistrySelect?.value || "").trim();
    const current = el.volunteerRoleSelect.value;
    const roles = (state.volunteers.ministryRoles || []).filter((role) => String(role.ministryId || "") === ministryId);
    el.volunteerRoleSelect.replaceChildren(new Option(roles.length ? "Default role: Member" : "Default role: Member", ""));
    roles.forEach((role) => {
      el.volunteerRoleSelect.appendChild(new Option(role.roleName || "Member", role.id || ""));
    });
    if (current && roles.some((role) => String(role.id || "") === current)) {
      el.volunteerRoleSelect.value = current;
    } else if (roles.length === 1) {
      el.volunteerRoleSelect.value = roles[0].id || "";
    }
    el.volunteerRoleSelect.disabled = !ministryId;
  }

  function getVolunteerRolesForMinistry(ministryId) {
    const id = String(ministryId || "").trim();
    if (!id) return [];
    return (state.volunteers.ministryRoles || []).filter((role) => String(role.ministryId || "") === id);
  }

  function buildVolunteerMemberTermsText(sourceText = "") {
    const text = String(sourceText || "").trim();
    if (text) return text;
    return "I understand and agree to serve according to this department's responsibilities, expectations, training requirements, and church safeguarding standards.";
  }

  async function ensureVolunteerDefaultRole(ministryId) {
    const id = String(ministryId || "").trim();
    if (!id) throw new Error("Choose a department.");
    const roles = getVolunteerRolesForMinistry(id);
    const memberRole =
      roles.find((role) => String(role.roleName || "").trim().toLowerCase() === "member") ||
      roles[0] ||
      null;
    if (memberRole?.id) return memberRole.id;

    const created = await apiRequest("/api/admin/church-life/ministry-roles", {
      method: "POST",
      body: {
        ministryId: id,
        roleName: "Member",
        defaultTermMonths: Number(el.volunteerTermLengthSelect?.value || 12),
        responsibilitiesTemplate: "",
        memberTermsRequired: true,
        memberTermsTitle: "Volunteer agreement",
        memberTermsText: buildVolunteerMemberTermsText(),
        active: true,
      },
    });
    const role = created?.ministryRole || created?.role || created;
    if (!role?.id) throw new Error("Could not create the default volunteer role.");
    state.volunteers.ministryRoles = [...(state.volunteers.ministryRoles || []), role];
    if (el.volunteerRoleSelect) {
      const previousMinistry = el.volunteerMinistrySelect?.value || "";
      updateVolunteerRoleOptions();
      if (el.volunteerMinistrySelect) el.volunteerMinistrySelect.value = previousMinistry;
      el.volunteerRoleSelect.value = role.id;
    }
    return role.id;
  }

  function renderVolunteerControls() {
    if (el.volunteerStartDateInput && !el.volunteerStartDateInput.value) {
      el.volunteerStartDateInput.value = isoTodayLocal();
    }
    if (el.volunteerTermLengthSelect && !el.volunteerTermLengthSelect.value) {
      el.volunteerTermLengthSelect.value = "12";
    }
    if (el.volunteerMemberSelect) {
      const current = el.volunteerMemberSelect.value;
      el.volunteerMemberSelect.replaceChildren(new Option("Select member", ""));
      (state.volunteers.members || []).forEach((member) => {
        const label = `${member.fullName || member.email || member.phone || "Unnamed member"}${member.role ? ` · ${labelizeToken(member.role)}` : ""}`;
        el.volunteerMemberSelect.appendChild(new Option(label, member.id || member.memberPk || ""));
      });
      if (current && Array.from(el.volunteerMemberSelect.options).some((option) => option.value === current)) {
        el.volunteerMemberSelect.value = current;
      }
    }
    if (el.volunteerMinistrySelect) {
      const current = el.volunteerMinistrySelect.value;
      el.volunteerMinistrySelect.replaceChildren(new Option("Select team", ""));
      (state.volunteers.ministries || []).forEach((ministry) => {
        el.volunteerMinistrySelect.appendChild(new Option(ministry.name || "Team", ministry.id || ""));
      });
      if (current && (state.volunteers.ministries || []).some((ministry) => String(ministry.id || "") === current)) {
        el.volunteerMinistrySelect.value = current;
      }
    }
    updateVolunteerRoleOptions();
  }

  function renderVolunteerTeams(teams = []) {
    if (el.volunteerTeamsGrid) {
      el.volunteerTeamsGrid.innerHTML = "";
      const fragment = document.createDocumentFragment();
      teams.forEach((team) => fragment.appendChild(renderVolunteerTeamCard(team)));
      el.volunteerTeamsGrid.appendChild(fragment);
    }
    if (el.volunteerTeamsEmpty) {
      el.volunteerTeamsEmpty.classList.toggle("hidden", teams.length > 0);
    }
  }

  async function manageVolunteerTeams() {
    await renderOperationsVolunteers();
    toast("Volunteer teams refreshed.", "info", 1600);
  }

  async function renderOperationsVolunteers() {
    if (el.volunteerTeamsLoading) el.volunteerTeamsLoading.classList.remove("hidden");
    if (el.volunteerTeamsEmpty) el.volunteerTeamsEmpty.classList.add("hidden");
    if (el.volunteerTeamsGrid) el.volunteerTeamsGrid.innerHTML = "";
    if (el.operationsVolunteersMeta) el.operationsVolunteersMeta.textContent = "Loading teams...";

    try {
      const [teamsData, ministriesData, rolesData, membersData, termsData] = await Promise.all([
        apiRequest("/api/admin/church-life/ministry-teams"),
        apiRequest("/api/admin/church-life/ministries" + buildQuery({ limit: 300 })),
        apiRequest("/api/admin/church-life/ministry-roles" + buildQuery({ limit: 500 })),
        apiRequest("/api/admin/church-life/volunteer-member-options" + buildQuery({ limit: 500 })),
        apiRequest("/api/admin/church-life/volunteer-terms" + buildQuery({ limit: 500, status: "ACTIVE" })),
      ]);
      const teams = Array.isArray(teamsData?.ministries) ? teamsData.ministries : [];
      state.volunteers = {
        ministries: Array.isArray(ministriesData?.ministries) ? ministriesData.ministries : [],
        ministryRoles: Array.isArray(rolesData?.ministryRoles) ? rolesData.ministryRoles : [],
        members: Array.isArray(membersData?.members) ? membersData.members : [],
        terms: Array.isArray(termsData?.volunteerTerms) ? termsData.volunteerTerms : [],
        teams,
        month: teamsData?.month || "",
      };
      if (el.volunteerTeamsLoading) el.volunteerTeamsLoading.classList.add("hidden");
      if (el.operationsVolunteersMeta) {
        el.operationsVolunteersMeta.textContent = `${formatCount(state.volunteers.ministries.length)} team(s) · ${formatCount(state.volunteers.terms.length)} active volunteer assignment(s) · ${formatVolunteerMonthLabel(state.volunteers.month)}`;
      }
      renderVolunteerControls();
      renderVolunteerTeams(teams);
    } catch (err) {
      if (el.volunteerTeamsLoading) el.volunteerTeamsLoading.classList.add("hidden");
      if (el.volunteerTeamsGrid) {
        el.volunteerTeamsGrid.innerHTML = "";
        el.volunteerTeamsGrid.appendChild(createEmptyStateNode(err?.message || "Could not load volunteer teams."));
      }
      toast(err?.message || "Could not load volunteer teams.", "error");
    }
  }

  async function submitVolunteerCreateTeam(event) {
    event?.preventDefault?.();
    const name = String(el.volunteerTeamNameInput?.value || "").trim();
    if (!name) return toast("Add a department or team name.", "error");
    const roleName = String(el.volunteerTeamRoleInput?.value || "Member").trim() || "Member";
    const jobDescription = String(el.volunteerTeamJobDescriptionInput?.value || "").trim();
    setBusy(el.volunteerCreateTeamBtn, true, "Creating...", "Create team");
    try {
      const created = await apiRequest("/api/admin/church-life/ministries", {
        method: "POST",
        body: {
          name,
          code: String(el.volunteerTeamCodeInput?.value || "").trim(),
          active: true,
        },
      });
      const ministryId = created?.ministry?.id;
      if (ministryId) {
        await apiRequest("/api/admin/church-life/ministry-roles", {
          method: "POST",
          body: {
            ministryId,
            roleName,
            defaultTermMonths: 12,
            responsibilitiesTemplate: jobDescription,
            memberTermsRequired: true,
            memberTermsTitle: `${name} volunteer agreement`,
            memberTermsText: buildVolunteerMemberTermsText(jobDescription),
            active: true,
          },
        });
      }
      el.volunteerCreateTeamForm?.reset();
      if (el.volunteerTeamRoleInput) el.volunteerTeamRoleInput.value = "Member";
      toast("Volunteer team created.", "success");
      await renderOperationsVolunteers();
    } finally {
      setBusy(el.volunteerCreateTeamBtn, false, "Creating...", "Create team");
    }
  }

  async function submitVolunteerAssignMember(event) {
    event?.preventDefault?.();
    const memberPk = String(el.volunteerMemberSelect?.value || "").trim();
    const ministryId = String(el.volunteerMinistrySelect?.value || "").trim();
    let ministryRoleId = String(el.volunteerRoleSelect?.value || "").trim();
    if (!memberPk) return toast("Choose a member.", "error");
    if (!ministryId) return toast("Choose a department.", "error");
    setBusy(el.volunteerAssignMemberBtn, true, "Adding...", "Add to team");
    try {
      if (!ministryRoleId) {
        ministryRoleId = await ensureVolunteerDefaultRole(ministryId);
      }
      await apiRequest("/api/admin/church-life/volunteer-terms", {
        method: "POST",
        body: {
          memberPk,
          ministryRoleId,
          roleType: el.volunteerRoleTypeSelect?.value || "MEMBER",
          startDate: el.volunteerStartDateInput?.value || isoTodayLocal(),
          termLengthMonths: Number(el.volunteerTermLengthSelect?.value || 12),
        },
      });
      if (el.volunteerMemberSelect) el.volunteerMemberSelect.value = "";
      if (el.volunteerRoleTypeSelect) el.volunteerRoleTypeSelect.value = "MEMBER";
      toast("Member added to volunteer team.", "success");
      await renderOperationsVolunteers();
    } finally {
      setBusy(el.volunteerAssignMemberBtn, false, "Adding...", "Add to team");
    }
  }

  async function endVolunteerTerm(termId, endReason) {
    const id = String(termId || "").trim();
    if (!id) return;
    const reason = String(endReason || "ENDED").trim().toUpperCase();
    const message = reason === "NON_RENEWED"
      ? "Remove this member from the volunteer team for performance?"
      : "Remove this member because they are no longer part of the church?";
    const ok = await confirmAction({ title: "Remove volunteer", body: message, okLabel: "Remove" });
    if (!ok) return;
    await apiRequest(`/api/admin/church-life/volunteer-terms/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body: {
        status: "ENDED",
        endReason: reason === "NON_RENEWED" ? "NON_RENEWED" : "ENDED",
        endDate: isoTodayLocal(),
      },
    });
    toast("Volunteer removed from team.", "success");
    await renderOperationsVolunteers();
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
              note.textContent = row?.pickedUpParentName
                ? `Collected by ${row.pickedUpParentName}`
                : "Checked out";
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

  function currentPlatformTierLabel() {
    return state.portalSettings?.platformFee?.tierLabel || state.portalSettings?.platformTier?.label || "this tier";
  }

  function lockedModuleCopy(moduleName) {
    const tier = currentPlatformTierLabel();
    if (moduleName === "communications") {
      return {
        eyebrow: "Growth required",
        title: `Comms is locked on ${tier}`,
        message: "Upgrade this church to Growth to use broadcasts, saved audiences, visitor follow-ups, and message templates.",
        features: ["Broadcasts", "Audiences", "Templates", "Follow-ups"],
      };
    }
    if (moduleName === "payroll") {
      return {
        eyebrow: "Growth required",
        title: `Payroll is locked on ${tier}`,
        message: "Upgrade this church to Growth to manage employees, pay runs, payslips, EMP201, and tax certificates.",
        features: ["Employee records", "Pay runs", "Payslips", "EMP201"],
      };
    }
    return {
      eyebrow: "Growth required",
      title: `Church Life is locked on ${tier}`,
      message: "Upgrade this church to Growth to use services, attendance, care, events, children, and volunteer tools.",
      features: ["Services", "Attendance", "Events", "Children"],
    };
  }

  function renderLockFeaturePills(container, features) {
    if (!container) return;
    container.innerHTML = "";
    (Array.isArray(features) ? features : []).forEach((feature) => {
      const pill = document.createElement("span");
      pill.textContent = feature;
      container.appendChild(pill);
    });
  }

  function setOperationsLockedState(locked, moduleName = "operations") {
    el.operationsLockedCard?.classList.toggle("hidden", !locked);
    $$("#panel-operations .operations-shell-tabs").forEach((node) => node.classList.toggle("hidden", locked));
    if (el.refreshOperationsBtn) {
      el.refreshOperationsBtn.classList.toggle("hidden", locked);
      el.refreshOperationsBtn.disabled = locked;
    }
    if (!locked) return;

    const copy = lockedModuleCopy(moduleName);
    if (el.operationsLockedEyebrow) el.operationsLockedEyebrow.textContent = copy.eyebrow;
    if (el.operationsLockedTitle) el.operationsLockedTitle.textContent = copy.title;
    if (el.operationsLockedMessage) el.operationsLockedMessage.textContent = copy.message;
    renderLockFeaturePills(el.operationsLockedFeatures, copy.features);
    $$("#panel-operations .operations-view").forEach((view) => view.classList.add("hidden"));
    el.communicationsGuideCard?.classList.add("hidden");
  }

  function renderOperationsLockedWorkspace(moduleName = "operations") {
    state.operationsServiceRows = [];
    state.operationsEventRows = [];
    setOperationsLockedState(true, moduleName);
  }

  async function loadOperationsWorkspace({ view = state.operationsView } = {}) {
    if (!canUseChurchLifeWorkspace()) {
      renderOperationsLockedWorkspace(isCommunicationsTab() ? "communications" : "operations");
      return;
    }
    setOperationsLockedState(false);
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

      const [broadcastsData, audiencesData, templatesData, usageData] = await Promise.all([
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/broadcasts" + buildQuery({ limit: 20 })), {
          broadcasts: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/broadcast-audiences" + buildQuery({ limit: 20 })), {
          audiences: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/church-life/broadcast-templates" + buildQuery({ limit: 20 })), {
          templates: [],
        }),
        safeWorkspaceRequest(() => apiRequest("/api/admin/messaging/usage"), {
          used: {},
          overage: {},
          allowance: 200,
          tier: "STARTER",
        }),
      ]);
      renderCommunicationsBroadcasts(broadcastsData, audiencesData, templatesData);
      renderMessagingUsage(usageData);
      return;
    }

    if (currentView === "volunteers") {
      await renderOperationsVolunteers();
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
    if (el.communicationsBroadcastTemplateKeySelect) {
      const current = String(el.communicationsBroadcastTemplateKeySelect.value || "");
      el.communicationsBroadcastTemplateKeySelect.innerHTML = '<option value="">Choose a channel template</option>';
      MESSAGE_TEMPLATE_OPTIONS.forEach((key) => {
        const option = document.createElement("option");
        option.value = key;
        option.textContent = labelizeToken(key, key);
        el.communicationsBroadcastTemplateKeySelect.appendChild(option);
      });
      el.communicationsBroadcastTemplateKeySelect.value = MESSAGE_TEMPLATE_OPTIONS.includes(current) ? current : "";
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

  function selectedBroadcastChannels() {
    const channels = [];
    if (el.communicationsBroadcastWhatsappInput?.checked) channels.push("WHATSAPP");
    if (el.communicationsBroadcastSmsInput?.checked) channels.push("SMS");
    if (el.communicationsBroadcastInAppInput?.checked) channels.push("IN_APP");
    return channels.length ? channels : ["IN_APP"];
  }

  function syncBroadcastChannelControls() {
    const channels = selectedBroadcastChannels();
    const requiresTemplate = channels.includes("WHATSAPP") || channels.includes("SMS");
    if (el.communicationsBroadcastTemplateKeySelect) {
      el.communicationsBroadcastTemplateKeySelect.disabled = !requiresTemplate;
      el.communicationsBroadcastTemplateKeySelect.required = requiresTemplate;
    }
    syncBroadcastUsageEstimate();
  }

  function syncBroadcastUsageEstimate() {
    if (!el.communicationsBroadcastUsageEstimate) return;
    const usage = state.communicationsMessagingUsage || {};
    const audienceSize = Number(state.operationsBroadcastAudienceRows?.find((row) => row.id === el.communicationsBroadcastAudienceSelect?.value)?.recipientCount || 0);
    const channels = selectedBroadcastChannels();
    const billablePerRecipient = (channels.includes("WHATSAPP") ? 1 : 0) + (channels.includes("SMS") ? 1 : 0);
    const used = Number(usage?.used?.totalBillable || 0);
    const allowance = usage?.allowance == null ? null : Number(usage.allowance || 0);
    const estimate = audienceSize && billablePerRecipient ? audienceSize * billablePerRecipient : billablePerRecipient ? "audience" : 0;
    const allowanceText = allowance == null ? "unlimited allowance" : `${formatCount(used)} / ${formatCount(allowance)} used`;
    el.communicationsBroadcastUsageEstimate.textContent = billablePerRecipient
      ? `About to send ~${estimate} billable unit(s). ${allowanceText}.`
      : `In-app only. ${allowanceText}.`;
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
    await loadMessagingUsage();
    populateBroadcastLibraryOptions();
    if (el.communicationsBroadcastForm) el.communicationsBroadcastForm.reset();
    if (el.communicationsBroadcastWhatsappInput) el.communicationsBroadcastWhatsappInput.checked = true;
    if (el.communicationsBroadcastSmsInput) el.communicationsBroadcastSmsInput.checked = true;
    if (el.communicationsBroadcastInAppInput) el.communicationsBroadcastInAppInput.checked = true;
    if (el.communicationsBroadcastSegmentKeySelect) el.communicationsBroadcastSegmentKeySelect.value = "ALL_MEMBERS";
    syncBroadcastChannelControls();
    syncBroadcastTagVisibility();
    el.communicationsBroadcastDialog.showModal();
  }

  async function submitBroadcastComposer(event) {
    event?.preventDefault?.();
    const title = String(el.communicationsBroadcastTitleInput?.value || "").trim();
    const body = String(el.communicationsBroadcastBodyInput?.value || "").trim();
    const templateId = String(el.communicationsBroadcastTemplateSelect?.value || "").trim();
    const templateKey = String(el.communicationsBroadcastTemplateKeySelect?.value || "").trim();
    const audienceId = String(el.communicationsBroadcastAudienceSelect?.value || "").trim();
    const segmentKey = String(el.communicationsBroadcastSegmentKeySelect?.value || "ALL_MEMBERS").trim().toUpperCase();
    const segmentTag = String(el.communicationsBroadcastSegmentTagInput?.value || "").trim();
    const channels = selectedBroadcastChannels();
    if (!title || !body) {
      toast("Broadcast title and message are required.", "error");
      return;
    }
    if ((channels.includes("WHATSAPP") || channels.includes("SMS")) && !templateKey) {
      toast("Choose a Twilio template for WhatsApp or SMS sends.", "error");
      el.communicationsBroadcastTemplateKeySelect?.focus();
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
          templateKey: templateKey || undefined,
          channels,
          idempotencyKey: `${Date.now()}-${Math.random().toString(16).slice(2)}`,
          audienceId: audienceId || undefined,
          segmentKey,
          segmentTag: segmentKey === "TAG" ? segmentTag : undefined,
        },
      });
      closeBroadcastComposer();
      toast("Broadcast sent.", "success");
      await loadOperationsWorkspace({ view: "broadcasts" });
      await loadMessagingUsage();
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
    state.financeView = "overview";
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
    state.currentTab = tabFromLocation();
    await Promise.all([loadProfile(), loadChurch()]);
    await loadPortalSettings();
    await verifyGrowthCheckoutFromLocation();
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
      const financeViewTrigger = origin.closest("[data-finance-view]:not([data-jump-tab])");
      if (financeViewTrigger) {
        const view = String(financeViewTrigger.getAttribute("data-finance-view") || "").trim();
        if (view) {
          setFinanceView(view);
          const targetId = String(financeViewTrigger.getAttribute("data-jump-anchor") || "").trim();
          const target = targetId ? document.getElementById(targetId) : null;
          if (target) window.setTimeout(() => target.scrollIntoView({ behavior: "smooth", block: "start" }), 80);
          return;
        }
      }
      const anchorTrigger = origin.closest("[data-jump-anchor]");
      if (anchorTrigger) {
        const targetId = String(anchorTrigger.getAttribute("data-jump-anchor") || "").trim();
        const target = targetId ? document.getElementById(targetId) : null;
        if (target) {
          target.scrollIntoView({ behavior: "smooth", block: "start" });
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
      const openMenu = trigger.closest("details[open]");
      if (openMenu) openMenu.removeAttribute("open");
      switchTab(tab, true, { resetOperationsView: tab === "operations" });
      if (tab === "finance") {
        const view = String(trigger.getAttribute("data-finance-view") || "").trim();
        if (view) setFinanceView(view);
      }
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

    if (el.refreshPayoutsBtn) {
      el.refreshPayoutsBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshPayoutsBtn, true, "Refreshing...", "Refresh");
          await loadFinancePayouts();
        } catch (err) {
          toast(err.message || "Could not refresh payouts", "error");
        } finally {
          setBusy(el.refreshPayoutsBtn, false, "Refreshing...", "Refresh");
        }
      });
    }

    if (el.applyAdminPayoutFiltersBtn) {
      el.applyAdminPayoutFiltersBtn.addEventListener("click", async () => {
        try {
          setBusy(el.applyAdminPayoutFiltersBtn, true, "Applying...", "Apply filters");
          await loadFinancePayouts();
        } catch (err) {
          toast(err.message || "Could not filter payouts", "error");
        } finally {
          setBusy(el.applyAdminPayoutFiltersBtn, false, "Applying...", "Apply filters");
        }
      });
    }

    if (el.printAnnualReportBtn) {
      el.printAnnualReportBtn.addEventListener("click", printAnnualFinanceReport);
    }

    if (el.refreshBudgetBtn) {
      el.refreshBudgetBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshBudgetBtn, true, "Refreshing...", "Refresh");
          await loadFinanceBudget();
        } catch (err) {
          toast(err.message || "Could not refresh budget", "error");
        } finally {
          setBusy(el.refreshBudgetBtn, false, "Refreshing...", "Refresh");
        }
      });
    }

    if (el.budgetMonthInput) {
      el.budgetMonthInput.value = state.financeBudgetMonth || defaultBudgetMonth();
      el.budgetMonthInput.addEventListener("change", async () => {
        try {
          await loadFinanceBudget();
        } catch (err) {
          toast(err.message || "Could not load budget month", "error");
        }
      });
    }

    if (el.budgetForm) {
      el.budgetForm.addEventListener("submit", async (event) => {
        try {
          await submitFinanceBudget(event);
        } catch (err) {
          toast(err.message || "Could not save budget", "error");
        }
      });
    }

    if (el.refreshPayrollBtn) {
      el.refreshPayrollBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshPayrollBtn, true, "Refreshing...", "Refresh");
          await loadPayrollWorkspace();
        } catch (err) {
          toast(err.message || "Could not refresh payroll", "error");
        } finally {
          setBusy(el.refreshPayrollBtn, false, "Refreshing...", "Refresh");
        }
      });
    }

    if (el.payrollEmployeeForm) {
      el.payrollEmployeeForm.addEventListener("submit", (event) => {
        submitPayrollEmployee(event).catch((err) => toast(err.message || "Could not save payroll employee", "error"));
      });
    }

    if (el.payrollEmployeeIdNumberInput) {
      ["input", "change", "blur"].forEach((eventName) => {
        el.payrollEmployeeIdNumberInput.addEventListener(eventName, syncPayrollEmployeeDobFromIdNumber);
      });
    }

    if (el.payrollEmployeeMemberSelect) {
      el.payrollEmployeeMemberSelect.addEventListener("change", applyPayrollMemberOption);
    }

    if (el.payrollRunForm) {
      el.payrollRunForm.addEventListener("submit", (event) => {
        submitPayrollRun(event).catch((err) => toast(err.message || "Could not create pay run", "error"));
      });
    }

    if (el.payrollEmployeesBody) {
      el.payrollEmployeesBody.addEventListener("click", (event) => {
        onPayrollEmployeeAction(event).catch((err) => toast(err.message || "Could not update payroll employee", "error"));
      });
    }

    if (el.payrollRunsBody) {
      el.payrollRunsBody.addEventListener("click", (event) => {
        onPayrollRunAction(event).catch((err) => toast(err.message || "Could not update payroll run", "error"));
      });
    }

    if (el.generateEmp201Btn) {
      el.generateEmp201Btn.addEventListener("click", () => {
        generatePayrollEmp201().catch((err) => toast(err.message || "Could not generate EMP201", "error"));
      });
    }

    if (el.generateTaxCertificatesBtn) {
      el.generateTaxCertificatesBtn.addEventListener("click", () => {
        generatePayrollTaxCertificates().catch((err) => toast(err.message || "Could not generate tax certificates", "error"));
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

    if (el.recordOtherIncomeBtn) {
      el.recordOtherIncomeBtn.addEventListener("click", async () => {
        try {
          setBusy(el.recordOtherIncomeBtn, true, "Recording...", "Record income");
          await recordOtherIncome();
        } catch (err) {
          toast(err.message || "Could not record income", "error");
        } finally {
          setBusy(el.recordOtherIncomeBtn, false, "Recording...", "Record income");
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

    if (el.recordPledgeBtn) {
      el.recordPledgeBtn.addEventListener("click", async () => {
        try {
          setBusy(el.recordPledgeBtn, true, "Recording...", "Record pledge");
          await recordFinancePledge();
        } catch (err) {
          toast(err.message || "Could not record pledge", "error");
        } finally {
          setBusy(el.recordPledgeBtn, false, "Recording...", "Record pledge");
        }
      });
    }

    if (el.financeExpensesBody) {
      el.financeExpensesBody.addEventListener("click", (event) => {
        void onFinanceExpenseAction(event);
      });
    }

    if (el.financeCashBody) {
      el.financeCashBody.addEventListener("click", (event) => {
        void onTransactionsAction(event);
      });
    }
    if (el.confirmAllCashGivingsBtn) {
      el.confirmAllCashGivingsBtn.addEventListener("click", async () => {
        try {
          await confirmAllCashGivings();
        } catch (err) {
          toast(err?.message || "Could not confirm cash records.", "error");
        }
      });
    }
    if (el.rejectAllCashGivingsBtn) {
      el.rejectAllCashGivingsBtn.addEventListener("click", async () => {
        try {
          await rejectAllCashGivings();
        } catch (err) {
          toast(err?.message || "Could not reject cash records.", "error");
        }
      });
    }

    if (el.financeCashDepositDateInput && !el.financeCashDepositDateInput.value) {
      el.financeCashDepositDateInput.value = isoTodayLocal();
    }
    applyCashDepositDefaultGivingRange();
    if (el.financeCashDepositDateInput) {
      el.financeCashDepositDateInput.addEventListener("change", () => {
        applyCashDepositDefaultGivingRange({ force: true });
      });
    }
    if (el.financeCashDepositForm) {
      el.financeCashDepositForm.addEventListener("submit", async (event) => {
        try {
          await submitFinanceCashDeposit(event);
        } catch (err) {
          toast(err.message || "Could not create cash deposit", "error");
        }
      });
    }
    if (el.financeCashDepositsBody) {
      el.financeCashDepositsBody.addEventListener("click", (event) => {
        void onFinanceCashDepositAction(event);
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
        const files = Array.from(event?.target?.files || []);
        if (!files.length) return;
        try {
          setBusy(el.importStatementBtn, true, "Importing...", "Import statement");
          await importStatementFiles(files);
        } catch (err) {
          toast(err.message || "Could not import statement", "error", 5000);
        } finally {
          if (el.statementImportFileInput) el.statementImportFileInput.value = "";
          setBusy(el.importStatementBtn, false, "Importing...", "Import statement");
        }
      });
    }
    if (el.expenseReceiptFileInput) {
      el.expenseReceiptFileInput.addEventListener("change", async (event) => {
        const file = Array.from(event?.target?.files || [])[0];
        if (!file) return;
        try {
          await uploadFinanceExpenseReceipt(file);
        } catch (err) {
          toast(err.message || "Could not attach receipt", "error", 5000);
        } finally {
          if (el.expenseReceiptFileInput) el.expenseReceiptFileInput.value = "";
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

    if (el.financePledgesBody) {
      el.financePledgesBody.addEventListener("click", (event) => {
        handleFinancePledgeAction(event).catch((err) => toast(err.message || "Could not update pledge", "error"));
      });
    }

    if (el.financeSection18aBody) {
      el.financeSection18aBody.addEventListener("click", (event) => {
        handleFinanceSection18aAction(event).catch((err) => toast(err.message || "Could not issue certificate", "error"));
      });
    }

    if (el.refreshSection18aBtn) {
      el.refreshSection18aBtn.addEventListener("click", async () => {
        try {
          setBusy(el.refreshSection18aBtn, true, "Refreshing...", "Refresh");
          const data = await loadFinanceSection18a();
          renderFinanceSection18a(data);
        } catch (err) {
          toast(err.message || "Could not refresh Section 18A certificates", "error");
        } finally {
          setBusy(el.refreshSection18aBtn, false, "Refreshing...", "Refresh");
        }
      });
    }

    if (el.financeSection18aTaxYearInput) {
      el.financeSection18aTaxYearInput.addEventListener("change", async () => {
        const year = Number(el.financeSection18aTaxYearInput.value || state.financeSection18aTaxYear);
        if (!Number.isInteger(year) || year < 2020 || year > 2100) {
          el.financeSection18aTaxYearInput.value = String(state.financeSection18aTaxYear);
          toast("Use a valid Section 18A tax year.", "error");
          return;
        }
        state.financeSection18aTaxYear = year;
        try {
          const data = await loadFinanceSection18a();
          renderFinanceSection18a(data);
        } catch (err) {
          toast(err.message || "Could not load Section 18A certificates", "error");
        }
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
          setBusy(el.openStatementPrintBtn, true, "Opening...", "Open printable");
          await openStatementPrintView();
          toast("Printable statement opened. Use Print to save as PDF.", "success", 4200);
        } catch (err) {
          toast(err.message || "Could not open printable statement", "error");
        } finally {
          setBusy(el.openStatementPrintBtn, false, "Opening...", "Open printable");
        }
      });
    }

    el.createFundForm.addEventListener("submit", onCreateFundSubmit);
    if (el.createProjectForm) {
      el.createProjectForm.addEventListener("submit", onCreateProjectSubmit);
    }
    if (el.createJobForm) {
      el.createJobForm.addEventListener("submit", onCreateJobSubmit);
    }
    if (el.resetJobBtn) {
      el.resetJobBtn.addEventListener("click", resetJobForm);
    }
    if (el.projectCoverImageInput) {
      el.projectCoverImageInput.addEventListener("input", syncProjectImagePreview);
      syncProjectImagePreview();
    }
    if (el.projectGalleryInput) {
      el.projectGalleryInput.addEventListener("input", syncProjectImagePreview);
    }
    if (el.projectCoverFileInput) {
      el.projectCoverFileInput.addEventListener("change", onProjectCoverFileChange);
    }
    if (el.projectImagePreview) {
      el.projectImagePreview.addEventListener("click", onProjectImagePreviewClick);
    }
    if (el.projectsBody) {
      el.projectsBody.addEventListener("click", (event) => {
        const button = event.target.closest("button[data-action][data-id]");
        if (!button) return;
        if (button.dataset.action === "preview-project-pictures") {
          const project = state.projects.find((item) => String(item.id || "") === String(button.dataset.id || ""));
          openProjectPicturePreview(project?.title || "Project pictures", projectRecordImages(project), 0);
          return;
        }
        if (button.dataset.action === "edit-project") {
          openProjectForEdit(button.dataset.id);
          return;
        }
        if (button.dataset.action === "share-project") {
          const project = state.projects.find((item) => String(item.id || "") === String(button.dataset.id || ""));
          const link = buildProjectShareUrl(project);
          if (!link) {
            toast("Project share link is not ready yet.", "error");
            return;
          }
          void copyToClipboard(link, "Project link copied for sharing.");
        }
      });
    }
    if (el.jobsBody) {
      el.jobsBody.addEventListener("click", (event) => {
        void handleJobsAction(event);
      });
    }
    if (el.jobApplicationsBody) {
      el.jobApplicationsBody.addEventListener("click", async (event) => {
        const button = event.target.closest("button[data-action='download-job-cv'][data-id]");
        if (!button) return;
        try {
          setBusy(button, true, "Downloading...", "Download");
          await downloadJobApplicationCv(button.dataset.id);
          toast("CV download started.", "success");
        } catch (err) {
          if (err.status === 401) return;
          toast(err.message || "Could not download CV.", "error");
        } finally {
          setBusy(button, false, "Downloading...", "Download");
        }
      });
    }

    el.refreshFundsBtn.addEventListener("click", async () => {
      try {
        await loadFunds();
        toast("Funds refreshed.", "info");
      } catch (err) {
        toast(err.message || "Could not refresh funds", "error");
      }
    });
    if (el.refreshProjectsBtn) {
      el.refreshProjectsBtn.addEventListener("click", async () => {
        try {
          await Promise.all([loadFunds(), loadProjects()]);
          toast("Projects refreshed.", "info");
        } catch (err) {
          toast(err.message || "Could not refresh projects", "error");
        }
      });
    }
    if (el.refreshJobsBtn) {
      el.refreshJobsBtn.addEventListener("click", async () => {
        try {
          await Promise.all([loadJobs(), loadJobApplications()]);
          toast("Church jobs refreshed.", "info");
        } catch (err) {
          toast(err.message || "Could not refresh jobs", "error");
        }
      });
    }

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

    [el.operationsEventsSearchInput, el.operationsEventsStatusFilter, el.operationsEventsTicketFilter].forEach((node) => {
      if (!node) return;
      const eventName = node.tagName === "SELECT" ? "change" : "input";
      node.addEventListener(eventName, () => {
        renderOperationsEvents({ events: state.operationsEventRows || [] });
      });
    });

    if (el.operationsEventsClearFiltersBtn) {
      el.operationsEventsClearFiltersBtn.addEventListener("click", () => {
        if (el.operationsEventsSearchInput) el.operationsEventsSearchInput.value = "";
        if (el.operationsEventsStatusFilter) el.operationsEventsStatusFilter.value = "";
        if (el.operationsEventsTicketFilter) el.operationsEventsTicketFilter.value = "";
        state.operationsEventFilters = { search: "", status: "", ticketMode: "" };
        renderOperationsEvents({ events: state.operationsEventRows || [] });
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

    if (el.volunteerManageTeamsBtn) {
      el.volunteerManageTeamsBtn.addEventListener("click", () => {
        manageVolunteerTeams().catch((err) => toast(err?.message || "Could not refresh volunteer teams.", "error"));
      });
    }

    if (el.volunteerCreateTeamForm) {
      el.volunteerCreateTeamForm.addEventListener("submit", (event) => {
        submitVolunteerCreateTeam(event).catch((err) => toast(err?.message || "Could not create volunteer team.", "error"));
      });
    }

    if (el.volunteerAssignMemberForm) {
      el.volunteerAssignMemberForm.addEventListener("submit", (event) => {
        submitVolunteerAssignMember(event).catch((err) => toast(err?.message || "Could not add member to team.", "error"));
      });
    }

    if (el.volunteerMinistrySelect) {
      el.volunteerMinistrySelect.addEventListener("change", updateVolunteerRoleOptions);
    }

    if (el.volunteerTeamsGrid) {
      el.volunteerTeamsGrid.addEventListener("click", (event) => {
        const removeButton = event.target?.closest?.("[data-volunteer-term-end]");
        if (removeButton) {
          const termId = removeButton.getAttribute("data-volunteer-term-end") || "";
          const reason = removeButton.getAttribute("data-end-reason") || "ENDED";
          endVolunteerTerm(termId, reason).catch((err) => toast(err?.message || "Could not remove volunteer.", "error"));
          return;
        }
        const button = event.target?.closest?.("[data-volunteer-team-pick]");
        if (!button || !el.volunteerMinistrySelect) return;
        el.volunteerMinistrySelect.value = button.getAttribute("data-volunteer-team-pick") || "";
        updateVolunteerRoleOptions();
        el.volunteerMemberSelect?.focus?.();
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
    [el.communicationsBroadcastWhatsappInput, el.communicationsBroadcastSmsInput, el.communicationsBroadcastInAppInput].forEach((input) => {
      if (input) input.addEventListener("change", syncBroadcastChannelControls);
    });
    if (el.communicationsBroadcastTemplateKeySelect) {
      el.communicationsBroadcastTemplateKeySelect.addEventListener("change", syncBroadcastUsageEstimate);
    }
    if (el.communicationsMessagingUsageRefreshBtn) {
      el.communicationsMessagingUsageRefreshBtn.addEventListener("click", async () => {
        await loadMessagingUsage();
        toast("Messaging usage refreshed.", "success");
      });
    }
    if (el.communicationsBroadcastAudienceSelect) {
      el.communicationsBroadcastAudienceSelect.addEventListener("change", () => {
        const selected = el.communicationsBroadcastAudienceSelect.selectedOptions?.[0];
        if (!selected) return;
        if (selected.value) {
          if (el.communicationsBroadcastSegmentKeySelect) el.communicationsBroadcastSegmentKeySelect.value = selected.dataset.segmentKey || "ALL_MEMBERS";
          if (el.communicationsBroadcastSegmentTagInput) el.communicationsBroadcastSegmentTagInput.value = selected.dataset.segmentTag || "";
          syncBroadcastTagVisibility();
          syncBroadcastUsageEstimate();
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

    if (el.section18aSettingsForm) {
      el.section18aSettingsForm.addEventListener("submit", onSaveSection18aSettings);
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

    window.addEventListener("popstate", () => {
      const parsed = pathToTab(window.location.pathname);
      switchTab(parsed, false, { resetOperationsView: parsed === "operations" });
    });
  }

  async function init() {
    installBrandLogoFallback();
    enhanceFinanceSubnavs();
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
