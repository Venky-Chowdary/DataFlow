import type { TransformRecipeBinding } from "../components/transfer/TransformLibraryPicker";

/**
 * A pinned Transform Library recipe, as Validate and Execute receive it (D400).
 *
 * Validate compiles this exact version against the source columns, so a step
 * on a column the source does not have is refused there, with the column named,
 * before a plan turns green; Execute then runs the same version preview ran.
 */
export interface RecipeBindingWire {
  transform_recipe_id?: string;
  transform_recipe_version?: number;
  transform_recipe_version_mode?: "pin" | "follow";
  transform_recipe_params?: Record<string, unknown>;
}

/** The binding's wire fields, or none when no Library recipe is applied. */
export function recipeBindingWire(
  binding: TransformRecipeBinding | null | undefined,
): RecipeBindingWire {
  if (!binding?.recipe_id) return {};
  return {
    transform_recipe_id: binding.recipe_id,
    transform_recipe_version: binding.version,
    transform_recipe_version_mode: binding.version_mode,
    transform_recipe_params: binding.params,
  };
}
