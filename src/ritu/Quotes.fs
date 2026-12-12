namespace Ritu

open System.Reflection
open Microsoft.FSharp.Quotations
open Microsoft.FSharp.Quotations.Patterns
open Microsoft.FSharp.Linq.RuntimeHelpers

/// Reads the function name (= Temporal type name) and arguments out of a quoted call like `<@ greet "x" @>`.
/// The function is either a module function (`let greet name = ...`) or a module-level value holding a
/// function (`let greetOnce = withOpts opts greet`); the latter is named after its binding.
module internal Quotes =
    let rec private strip (e: Expr) =
        match e with
        | Lambda(_, b) -> strip b
        | Let(_, _, b) -> strip b
        | Coerce(x, _) -> strip x
        | _ -> e

    /// Flattens `Application(Application(f, a), b)` into `f, [a; b]`.
    let rec private collect (e: Expr) (args: Expr list) =
        match e with
        | Application(f, a) -> collect f (a :: args)
        | _ -> e, args

    /// Name, the method if it is a module function, and the argument expressions.
    let private find (e: Expr) : string * MethodInfo option * Expr list =
        match strip e with
        | Call(None, mi, args) -> mi.Name, Some mi, args
        | stripped ->
            match collect stripped [] with
            | PropertyGet(None, pi, []), args -> pi.Name, None, args
            | _ ->
                invalidArg "call" $"Expected a direct call to a module function or value, e.g. `greet name`, but got: %A{e}"

    /// The module function referenced by a quoted function value like `<@ greet @>`.
    let methodOf (e: Expr) =
        match find e with
        | _, Some mi, _ -> mi
        | name, None, _ -> invalidArg "call" $"'%s{name}' is a value, not a module function"

    /// Name of the function being called/referenced, and its method (None for a function-valued binding).
    let nameAndMethod (e: Expr) =
        let name, mi, _ = find e
        name, mi

    /// Name and evaluated arguments of the call.
    let nameAndArgs (e: Expr) : string * obj list =
        let name, _, args = find e
        name, args |> List.map LeafExpressionConverter.EvaluateQuotation

    /// Evaluates the whole quoted call. For activities this builds the (lazy) `Activity<'o>`, which
    /// exposes the options attached with `withOpts` without running the activity body.
    let evaluate (e: Expr) : obj = LeafExpressionConverter.EvaluateQuotation e
