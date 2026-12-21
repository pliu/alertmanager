import { createContext, useContext } from "./vendor/htm-preact.js";

export const Access = createContext(null);

export function useAccess() {
  const access = useContext(Access);
  return {
    ...access,
    canSilence: team => team ? access.writable.includes(team) : access.writable.length > 0,
  };
}
