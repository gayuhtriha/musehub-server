import { afterEach } from "vitest";
import { clearControlPlaneAlarms } from "./helpers";

afterEach(async () => {
  await clearControlPlaneAlarms();
});
