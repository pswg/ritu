namespace Ritu

open System.Reflection
open Microsoft.FSharp.Quotations
open Microsoft.FSharp.Quotations.Patterns
open Microsoft.FSharp.Linq.RuntimeHelpers

/// Reads the function name (= Temporal type name) and arguments out of a quoted call like `<@ greet "x" @>`.
module internal Quotes =
    let rec private strip (e: Expr) =
        match e with
        | Lambda(_, b) -> strip b
        | Let(_, _, b) -> strip b
        | Coerce(x, _) -> strip x
        | _ -> e

    let private find (e: Expr) : MethodInfo * Expr list =
        match strip e with
        | Call(None, mi, args) -> mi, args
        | Application _ | _ ->
            invalidArg "call" $"Expected a direct call to a module function, e.g. `greet name`, but got: %A{e}"

    /// The module function referenced by a quoted function value like `<@ greet @>`.
    let methodOf (e: Expr) = find e |> fst

    /// Name of the function being called/referenced.
    let nameOf (e: Expr) = (find e |> fst).Name

    /// Name and evaluated arguments of the call.
    let nameAndArgs (e: Expr) : string * obj list =
        let mi, args = find e
        mi.Name, args |> List.map LeafExpressionConverter.EvaluateQuotation
