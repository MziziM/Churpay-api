import { PaymentGateway, makeGatewayError } from "./payment-gateway.js";

function notImplementedError(method) {
  return makeGatewayError(`Payment provider peach is not implemented yet (${method}). Keep payment_provider as paystack for checkout.`, {
    code: "PAYMENT_PROVIDER_NOT_IMPLEMENTED",
    statusCode: 501,
    details: { provider: "peach", method },
  });
}

export class PeachGateway extends PaymentGateway {
  constructor(options = {}) {
    super();
    this.provider = "peach";
    this.logger = options.logger || console;
  }

  async createIntent(_input = {}) {
    throw notImplementedError("createIntent");
  }

  async getIntentStatus(_input = {}) {
    throw notImplementedError("getIntentStatus");
  }

  async handleWebhook(_input = {}) {
    throw notImplementedError("handleWebhook");
  }

  async refund(_input = {}) {
    throw notImplementedError("refund");
  }
}
