/// Macro to derive numeric map operations with optional struct fields
macro_rules! derive_numeric_map {

    // Case 1: Unit struct with multiple input type implementations
    ($name:ident, [$($in_type:ty),+ $(,)?] => $out_type:ty, |$item:ident| $body:expr) => {


        #[derive(Clone, Debug, Default)]
        pub struct $name;

        $(
            impl $crate::compute::traits::MapFn<$in_type, $out_type> for $name {
                #[allow(
                    clippy::cast_precision_loss,
                    clippy::cast_possible_truncation,
                    clippy::cast_possible_wrap
                )]
                fn apply(&self, $item: $in_type) -> $out_type {
                    $body
                }
            }
        )+

        impl $crate::compute::traits::SerializableOp for $name {
            fn to_serialized_op(&self) -> $crate::compute::rdd::ops::serialized::SerializedOp {
                $crate::compute::rdd::ops::serialized::SerializedOp::$name
            }
        }
    };

    // Case 2: Struct with fields and multiple input type implementations
    ($name:ident { $($field:ident: $field_ty:ty),+ $(,)? }, [$($in_type:ty),+ $(,)?] => $out_type:ty, |$item:ident, $this:ident| $body:expr) => {
        #[derive(Clone, Debug)]
        pub struct $name {
            $(pub $field: $field_ty),+
        }

        $(
            impl $crate::compute::traits::MapFn<$in_type, $out_type> for $name {

                #[allow(
                    clippy::cast_precision_loss,
                    clippy::cast_possible_truncation,
                    clippy::cast_possible_wrap
                )]
                fn apply(&self, $item: $in_type) -> $out_type {
                    let $this = self;
                    $body
                }
            }
        )+

        impl $crate::compute::traits::SerializableOp for $name {
            fn to_serialized_op(&self) -> $crate::compute::rdd::ops::serialized::SerializedOp {
                $crate::compute::rdd::ops::serialized::SerializedOp::$name {
                    $($field: self.$field.clone()),+
                }
            }
        }
    };

    // Case 3: Unit struct (no fields) with single input type
    ($name:ident, $in_type:ty => $out_type:ty, |$item:ident| $body:expr) => {
        #[derive(Clone, Debug, Default)]
        pub struct $name;

        impl $crate::compute::traits::MapFn<$in_type, $out_type> for $name {
            #[allow(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_possible_wrap
            )]
            fn apply(&self, $item: $in_type) -> $out_type {
                $body
            }
        }

        impl $crate::compute::traits::SerializableOp for $name {
            fn to_serialized_op(&self) -> $crate::compute::rdd::ops::serialized::SerializedOp {
                $crate::compute::rdd::ops::serialized::SerializedOp::$name
            }
        }
    };

    // Case 4: Struct with fields and single input type
    ($name:ident { $($field:ident: $field_ty:ty),+ $(,)? }, $in_type:ty => $out_type:ty, |$item:ident, $this:ident| $body:expr) => {
        #[derive(Clone, Debug)]
        pub struct $name {
            $(pub $field: $field_ty),+
        }

        impl $crate::compute::traits::MapFn<$in_type, $out_type> for $name {
            #[allow(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_possible_wrap
            )]
            fn apply(&self, $item: $in_type) -> $out_type {
                let $this = self;
                $body
            }
        }

        impl $crate::compute::traits::SerializableOp for $name {
            fn to_serialized_op(&self) -> $crate::compute::rdd::ops::serialized::SerializedOp {
                $crate::compute::rdd::ops::serialized::SerializedOp::$name {
                    $($field: self.$field.clone()),+
                }
            }
        }
    };

}

derive_numeric_map!(Abs, [f64, i64] => f64, |item| (item as f64).abs());
derive_numeric_map!(Floor, f64 => i64, |item| item.floor() as i64);
derive_numeric_map!(Mul { multiplier: f64 }, [f64, i64] => f64, |item, this| (item as f64) * this.multiplier);
derive_numeric_map!(Add { offset: f64 }, [f64, i64] => f64, |item, this| (item as f64) + this.offset);
derive_numeric_map!(Pow { exponent: f64 }, f64 => f64, |item, this| item.powf(this.exponent));
